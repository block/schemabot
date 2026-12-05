# The aws create animation in docs/aws.md. Render it with
# scripts/render-aws-create-demo.sh, which builds the demo binary this tape
# runs as `schemabot`. Nothing reaches AWS: see TestAWSCreateDemo.

Output assets/aws-create-demo.gif

Set Shell "bash"
Set FontSize 15
Set Width 1100
Set Height 840
Set Padding 24
Set Framerate 20
Set PlaybackSpeed 1.0
Set TypingSpeed 60ms
Set Theme { "name": "SchemaBot Dark", "black": "#1f2328", "red": "#ff7b72", "green": "#3fb950", "yellow": "#d29922", "blue": "#79c0ff", "magenta": "#d2a8ff", "cyan": "#a5d6ff", "white": "#c9d1d9", "brightBlack": "#6e7681", "brightRed": "#ffa198", "brightGreen": "#56d364", "brightYellow": "#e3b341", "brightBlue": "#a5d6ff", "brightMagenta": "#d2a8ff", "brightCyan": "#b3f0ff", "brightWhite": "#f0f6fc", "background": "#0d1117", "foreground": "#e6edf3", "selection": "#264f78", "cursor": "#79c0ff" }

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
Wait+Screen@60s /SchemaBot is running/
Sleep 4s
