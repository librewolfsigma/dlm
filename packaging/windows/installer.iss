#define MyAppName "DLM"
#define MyAppVersion "0.1.0"

[Setup]
AppId={{7E8B44B1-6B4C-4B2A-9F7A-9B0D31A7C210}
AppName={#MyAppName}
AppVersion={#MyAppVersion}
DefaultDirName={autopf}\DLM
DefaultGroupName=DLM
OutputBaseFilename=DLM-Setup-{#MyAppVersion}
Compression=lzma2
SolidCompression=yes
PrivilegesRequired=lowest

[Files]
Source: "dist\dlm-daemon.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "dist\dlm-native-host.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "dist\dlm-cli.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "dist\dlm-ui-qt.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "dist\com.dlm.host.chromium.json"; DestDir: "{app}\native-messaging"; Flags: ignoreversion
Source: "dist\com.dlm.host.firefox.json"; DestDir: "{app}\native-messaging"; Flags: ignoreversion

[Icons]
Name: "{group}\DLM"; Filename: "{app}\dlm-ui-qt.exe"
Name: "{userstartup}\DLM Daemon"; Filename: "{app}\dlm-daemon.exe"

[Registry]
Root: HKCU; Subkey: "Software\Google\Chrome\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.chromium.json"; Flags: uninsdeletekey
Root: HKCU; Subkey: "Software\Microsoft\Edge\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.chromium.json"; Flags: uninsdeletekey
Root: HKCU; Subkey: "Software\Mozilla\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.firefox.json"; Flags: uninsdeletekey
