use std::io::Cursor;

use attnx_agent::ToolOutput;
use attnx_models::Part;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use image::codecs::jpeg::JpegEncoder;
use image::imageops::FilterType;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};

/// How much of a file tells what image it is.
pub(crate) const HEAD: usize = 32;

/// The longest side of an image that a model gets. The strictest documented limit is Anthropic's:
/// 3,000 px, once a request has more than 20 images. OpenAI's limit of 30,000 patches of 32 px is
/// far away. pi sends 2,000 px, which keeps a picture of a whole screen legible.
const MAX_SIDE: u32 = 2000;

/// The longest base64 text of an image. Amazon Bedrock takes 5 MB, and the others take more.
const MAX_BASE64: usize = 4_500_000;

/// The most memory that an image can take. A few bytes can claim to be an image that no memory holds.
/// The largest photo of a phone has 200 megapixels, which take 600 MB.
const MAX_DECODED: u64 = 1 << 30;

const JPEG_QUALITIES: [u8; 3] = [80, 60, 40];

pub(crate) fn format(head: &[u8]) -> Option<ImageFormat> {
    use ImageFormat::{Gif, Jpeg, Png, WebP};
    let format = image::guess_format(head).ok()?;
    [Gif, Jpeg, Png, WebP].contains(&format).then_some(format)
}

/// The image as the model can take it, made smaller when it is too large.
pub(crate) fn show(path: &str, content: &[u8], format: ImageFormat) -> Result<ToolOutput, String> {
    let unreadable = |error| format!("Could not read the image {path}: {error}.");
    let reader = ImageReader::with_format(Cursor::new(content), format);
    let mut decoder = reader.into_decoder().map_err(unreadable)?;
    let mut limits = Limits::default();
    limits.max_alloc = Some(MAX_DECODED);
    let size = limits.reserve(decoder.total_bytes());
    size.and_then(|()| decoder.set_limits(limits))
        .map_err(unreadable)?;
    let orientation = decoder.orientation().map_err(unreadable)?;
    let mut image = DynamicImage::from_decoder(decoder).map_err(unreadable)?;
    let upright = orientation == image::metadata::Orientation::NoTransforms;
    image.apply_orientation(orientation);
    let (width, height) = (image.width(), image.height());
    let fits = width.max(height) <= MAX_SIDE && base64_length(content.len()) <= MAX_BASE64;
    // OpenAI takes no GIF that moves.
    if fits && upright && format != ImageFormat::Gif {
        return Ok(shown(
            path,
            content,
            format,
            (width, height),
            (width, height),
        ));
    }
    let mut side = MAX_SIDE.min(width.max(height));
    loop {
        if width.max(height) > side {
            image = image.resize(side, side, FilterType::CatmullRom);
        }
        if let Some((encoded, format)) = encode(&image, format == ImageFormat::Jpeg) {
            let size = (image.width(), image.height());
            return Ok(shown(path, &encoded, format, (width, height), size));
        }
        side = side / 4 * 3;
        if side == 0 {
            return Err(format!("Could not make the image {path} small enough."));
        }
    }
}

/// The image in the first form that is small enough.
fn encode(image: &DynamicImage, is_photo: bool) -> Option<(Vec<u8>, ImageFormat)> {
    let fits = |bytes: &Vec<u8>| base64_length(bytes.len()) <= MAX_BASE64;
    let png = || {
        let mut bytes = Cursor::new(Vec::new());
        image.write_to(&mut bytes, ImageFormat::Png).ok()?;
        Some((bytes.into_inner(), ImageFormat::Png)).filter(|(bytes, _)| fits(bytes))
    };
    let jpeg = || {
        let image = image.to_rgb8();
        JPEG_QUALITIES.into_iter().find_map(|quality| {
            let mut bytes = Vec::new();
            let encoder = JpegEncoder::new_with_quality(&mut bytes, quality);
            image.write_with_encoder(encoder).ok()?;
            Some((bytes, ImageFormat::Jpeg)).filter(|(bytes, _)| fits(bytes))
        })
    };
    match is_photo {
        true => jpeg(),
        false => png().or_else(jpeg),
    }
}

fn base64_length(bytes: usize) -> usize {
    bytes.div_ceil(3) * 4
}

fn shown(
    path: &str,
    bytes: &[u8],
    format: ImageFormat,
    from: (u32, u32),
    to: (u32, u32),
) -> ToolOutput {
    let mut note = format!("The image {path}, {} x {} pixels.", from.0, from.1);
    if from != to {
        note += &format!(
            " You see it at {} x {}. Multiply a position in it by {:.3} to get the one in the file.",
            to.0,
            to.1,
            f64::from(from.0.max(from.1)) / f64::from(to.0.max(to.1))
        );
    }
    let image = Part::Image {
        data: BASE64_STANDARD.encode(bytes),
        mime_type: format.to_mime_type().into(),
    };
    ToolOutput {
        content: vec![Part::text(note), image],
        ..ToolOutput::default()
    }
}
