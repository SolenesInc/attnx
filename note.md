# A model that waits for a long command ends its turn

On a real task GPT-6.2 Sol spent most of its calls on watching a test run. What attnx tells the model about a command in the background now says to end the turn when nothing else is left to do, because the message about its end starts the next one. GPT-6.3 Astra did that on the next real task.

Version 0.1.3.
