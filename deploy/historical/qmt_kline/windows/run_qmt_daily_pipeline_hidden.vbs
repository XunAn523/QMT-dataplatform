Option Explicit

Function QuoteArgument(value)
    QuoteArgument = Chr(34) & value & Chr(34)
End Function

If WScript.Arguments.Count <> 2 Then
    WScript.Quit 64
End If

Dim shell, command, exitCode
Set shell = CreateObject("WScript.Shell")
command = "powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File " _
    & QuoteArgument(WScript.Arguments(0)) _
    & " -EnvironmentFile " _
    & QuoteArgument(WScript.Arguments(1))
exitCode = shell.Run(command, 0, True)
WScript.Quit exitCode
