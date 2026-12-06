' Menjalankan agent tanpa jendela. Taruh pintasan file ini di folder Startup (Win+R, ketik shell:startup).
Set sh = CreateObject("WScript.Shell")
dir = CreateObject("Scripting.FileSystemObject").GetParentFolderName(WScript.ScriptFullName)
sh.CurrentDirectory = dir
sh.Run """" & dir & "\laptop-agent.exe"" agent.toml", 0, False
