# The aws create animation in docs/aws.md. Render it with
# scripts/render-aws-create-demo.sh, which builds the demo binary this tape
# runs as `schemabot`, adds the output and the shared terminal colors, and
# draws each frame inside the page every CLI GIF shares. Nothing reaches
# AWS: see TestAWSCreateDemo.

# The page puts the padding around the terminal, so the recording has none.
Set Shell "bash"
Set FontFamily "Menlo"
Set FontSize 15
Set LineHeight 1.15
Set Width 990
Set Height 800
Set Padding 0
Set Framerate 20
Set PlaybackSpeed 1.0
Set TypingSpeed 60ms

Hide
Type "export PS1='$ ' COLORFGBG='15;0' && schemabot() { ./bin/aws-create-demo -test.run TestAWSCreateDemo; } && clear"
Enter
Show

Sleep 600ms
Type "schemabot aws create"
Sleep 500ms
Enter
Wait+Screen /enter continue/
Sleep 1500ms
Down
Sleep 700ms
Up
Sleep 700ms
Enter
Wait+Screen /enter create/
Sleep 3500ms
Enter
# The still in docs/aws.md: the step list while the database is created.
# Creating the GitHub App scrolls the screen, and vhs matches a screen from
# the top of its scrollback, so the still is timed instead: the demo is
# deterministic, and the database is about two seconds in at this point.
Sleep 12500ms
Screenshot bin/aws-create-steps.png
# The tape ends at the prompt the command returns to.
Wait+Line@60s /^\$\s*$/
Sleep 4s
