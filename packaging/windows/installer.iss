#define MyAppName "Seaway"
#define MyAppVersion "0.0.1"

[Setup]
AppId={{7E8B44B1-6B4C-4B2A-9F7A-9B0D31A7C210}
AppName={#MyAppName}
AppVersion={#MyAppVersion}
DefaultDirName={autopf}\Seaway
DefaultGroupName=Seaway
OutputBaseFilename=Seaway-Setup-{#MyAppVersion}
SetupIconFile=..\..\apps\ui-qt\resources\seaway.ico
UninstallDisplayIcon={app}\dlm-ui-qt.exe
Compression=lzma2
SolidCompression=yes
PrivilegesRequired=lowest

[Tasks]
Name: "autostart"; Description: "Start Seaway daemon automatically when I sign in"; Flags: unchecked

[Files]
; Expects `dist\` populated by CI (`windeployqt --release --no-translations dist\dlm-ui-qt.exe`).
Source: "dist\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs
Source: "..\native-messaging\com.dlm.host.chromium.json.in"; DestDir: "{app}\native-messaging"; Flags: ignoreversion
Source: "..\native-messaging\com.dlm.host.firefox.json.in"; DestDir: "{app}\native-messaging"; Flags: ignoreversion
Source: "..\..\THIRD_PARTY_NOTICES.md"; DestDir: "{app}"; Flags: ignoreversion
Source: "..\..\LICENSE"; DestDir: "{app}"; Flags: ignoreversion

[Icons]
Name: "{group}\Seaway"; Filename: "{app}\dlm-ui-qt.exe"
Name: "{userstartup}\Seaway Daemon"; Filename: "{app}\dlm-daemon.exe"; Tasks: autostart

[Registry]
Root: HKCU; Subkey: "Software\Google\Chrome\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.chromium.json"; Flags: uninsdeletekey
Root: HKCU; Subkey: "Software\Microsoft\Edge\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.chromium.json"; Flags: uninsdeletekey
Root: HKCU; Subkey: "Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.chromium.json"; Flags: uninsdeletekey
Root: HKCU; Subkey: "Software\Mozilla\NativeMessagingHosts\com.dlm.host"; ValueType: string; ValueData: "{app}\native-messaging\com.dlm.host.firefox.json"; Flags: uninsdeletekey

[Code]
function JsonEscape(const S: String): String;
begin
  Result := S;
  StringChangeEx(Result, '\', '\\', True);
  StringChangeEx(Result, '"', '\"', True);
end;

procedure WriteManifest(const TemplatePath, OutPath, HostExe: String);
var
  Raw: AnsiString;
  Text: String;
begin
  if LoadStringFromFile(TemplatePath, Raw) then
  begin
    Text := String(Raw);
    StringChangeEx(Text, '@HOST_BINARY_PATH@', JsonEscape(HostExe), True);
    SaveStringToFile(OutPath, Utf8Encode(Text), False);
  end;
end;

procedure CurStepChanged(CurStep: TSetupStep);
var
  HostExe: String;
begin
  if CurStep = ssPostInstall then
  begin
    HostExe := ExpandConstant('{app}\dlm-native-host.exe');
    WriteManifest(
      ExpandConstant('{app}\native-messaging\com.dlm.host.chromium.json.in'),
      ExpandConstant('{app}\native-messaging\com.dlm.host.chromium.json'),
      HostExe
    );
    WriteManifest(
      ExpandConstant('{app}\native-messaging\com.dlm.host.firefox.json.in'),
      ExpandConstant('{app}\native-messaging\com.dlm.host.firefox.json'),
      HostExe
    );
  end;
end;
