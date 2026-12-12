' Starts SMW with no terminal window. Double-click this (or the Desktop shortcut).
Set sh = CreateObject("WScript.Shell")
here = CreateObject("Scripting.FileSystemObject").GetParentFolderName(WScript.ScriptFullName)
py = here & "\.venv\Scripts\pythonw.exe"
If Not CreateObject("Scripting.FileSystemObject").FileExists(py) Then py = "pythonw"
sh.CurrentDirectory = here
sh.Run """" & py & """ """ & here & "\smw_app.pyw""", 0, False
