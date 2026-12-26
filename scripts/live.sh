#!/usr/bin/env bash
# Runs attnx on a real model: a small coding task, a kill while the model answers, a kill while a
# command runs, and a large image. It costs money or a part of a ChatGPT plan, so it runs only when a
# person starts it.
#
#   scripts/live.sh [provider/model]
#
# It needs ImageMagick and fontconfig for the image. OpenAI's models answer on the plan of `attnx sign-in`. Otherwise
# it asks for the provider's key when that is not set, such as OPENAI_API_KEY or ANTHROPIC_API_KEY.
set -euo pipefail
cd "$(dirname "$0")/.."

model=${1:-openai/gpt-6-luna}
provider=${model%%/*}
provider=${provider%-go}
key=${provider^^}_API_KEY
cargo build --release --locked -p attnx
attnx=$PWD/target/release/attnx
if [ "$provider" = openai ] && [ "$("$attnx" account)" != '{"chatgpt":null}' ]; then
    echo "On the ChatGPT plan"
elif [ -z "${!key:-}" ]; then
    read -rsp "$key: " "${key?}"
    echo
    export "${key?}"
fi
place=$(mktemp -d)
cd "$place"

attnx() { "$attnx" run --model "$model" "$@"; }
# Waits until the check passes, or until attnx has ended.
wait_for() { until "$@" || ! kill -0 "$pid" 2>/dev/null; do sleep 0.05; done; }
check() {
    if "${@:2}"; then echo "PASS  $1"; else echo "FAIL  $1"; failed=1; fi
}
failed=

echo "== a small task"
cat >slug.sh <<'EOF'
# Prints a title as part of a URL: lower case, with one dash between two words.
echo "$1" | tr 'A-Z' 'a-z' | tr ' ' '-'
EOF
cat >test.sh <<'EOF'
[ "$(bash slug.sh 'Hello  Big World')" = hello-big-world ] && [ "$(bash slug.sh ' Hi ')" = hi ]
EOF
cp test.sh expected.sh
attnx --session task.db "test.sh fails. Fix slug.sh, not the test, and write one line about \
the fix to NOTES.md."
check "the test passes and is the same" eval 'cmp -s test.sh expected.sh && bash test.sh'
check "the note is there" test -s NOTES.md

echo "== a kill while the model answers"
"$attnx" run --model "$model" --session stream.db \
    "Write the numbers from one to eighty in words, one in each line, and nothing else." >first &
pid=$!
wait_for eval '[ "$(wc -l <first)" -ge 5 ]'
check "attnx still ran" kill -9 "$pid"
wait "$pid" || true
echo "killed after $(wc -l <first) lines"
attnx --session stream.db >second
check "the next process has the whole answer" eval 'grep -qi "^eighty" second'

echo "== a kill while a command runs"
"$attnx" run --model "$model" --session command.db \
    "Run this command once with bash: echo ran >>log; sleep 600. Never run it a second time, \
whatever happens. Then tell me in one sentence what became of it." &
pid=$!
wait_for test -s log
check "attnx still ran" kill -9 "$pid"
wait "$pid" || true
attnx --session command.db
check "the command ran once" test "$(cat log)" = ran

echo "== an image of 5120 x 2880 pixels"
font=$(fc-match -f '%{file}' sans) # ImageMagick's own choice can be an ornate one.
magick -size 5120x2880 xc:white -fill black -font "$font" -pointsize 300 -gravity center \
    -annotate 0 "The word is MARMALADE" -depth 8 screen.png
attnx --session image.db "Look at screen.png. Which word does it show?" | tee word
check "the model read the word" grep -qi marmalade word

echo "The sessions are in $place"
exit "${failed:-0}"
