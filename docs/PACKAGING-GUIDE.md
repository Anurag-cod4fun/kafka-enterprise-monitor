# How this app was turned into a Windows `.exe`

A from-scratch walkthrough of everything that was done to `KafkaEnterpriseMoniter`, why each piece was needed, and how to repeat it on any Electron + backend project.

---

## 0. The mental model first

Three things are easy to confuse. Keep them separate:

| Thing                | What it is                                                                                    | Command here       |
| -------------------- | --------------------------------------------------------------------------------------------- | ------------------ |
| **Dev run**          | Vite dev server + Electron pointed at `localhost:5173`                                        | `npm run dev`      |
| **Production build** | Static files in `dist/` produced by Vite                                                      | `npm run build`    |
| **Packaged app**     | `dist/` + `electron/` + backend jar wrapped in a Chromium+Node runtime, installed as a `.exe` | `npm run dist:win` |

The `.exe` is **not** a compiled version of your TypeScript. It is:

```
Kafka Operations.exe            <- a renamed copy of electron.exe
resources/
  app.asar                      <- your dist/ + electron/ bundled into one archive
  app.asar.unpacked/            <- files that cannot live inside an asar (native bins, icons)
  backend/
    kafka-operations-service.jar
```

So "making an exe" = **bundling a browser + Node runtime + your files into one folder, then wrapping that folder in an installer.** You never compile the frontend to native code.

---

## 1. Prerequisites

- Node.js 20+ (you have v24)
- `electron` — already present (`devDependencies`)
- `electron-builder` — the packaging tool
- For a Java backend: JDK 21+ and Maven, plus the fat jar

```powershell
npm install -D electron-builder
```

Two packaging tools exist: **electron-forge** (maker-based, great for new projects) and **electron-builder** (config-driven, strong Windows/NSIS support). This project uses **electron-builder** because the config lives in `package.json` and NSIS installers are first-class.

---

## 2. Step 1 — `main` entry point (the #1 forgotten step)

Electron **must** know which file boots the app. Without this, `electron-builder` fails with _"Application entry file does not exist"_.

```json
"main": "electron/main.cjs"
```

Note it's `.cjs`, not `.js`. Your `package.json` has `"type": "module"` (needed by Vite), which makes every `.js` file an ES module. Electron's main process traditionally uses `require()`, so naming it `.cjs` keeps CommonJS semantics without changing the project to ESM. (Electron 28+ can do ESM main, but `.cjs` is the low-risk path.)

---

## 3. Step 2 — `base: './'` in Vite (the silent killer)

This was the single most important fix. Vite defaults to `base: '/'`, which produces:

```html
<script src="/assets/index-abc123.js"></script>
```

On a web server that's fine. Inside Electron the page is loaded as:

```
file:///C:/Program Files/Kafka Operations/resources/app.asar/dist/index.html
```

A path starting with `/` now means **the root of the C: drive**, so the script 404s and you get a white window with no errors on screen. `base: './'` produces:

```html
<script src="./assets/index-abc123.js"></script>
```

`vite.config.ts`:

```ts
import { defineConfig } from "vite";

export default defineConfig({
  base: "./", // required for file:// loading
  server: { port: 5173, strictPort: true }, // dev server port is fixed & known
  build: { outDir: "dist" },
});
```

> Rule of thumb: **any** Electron app whose renderer is a web build needs a relative base.

---

## 4. Step 3 — teach `main.cjs` two modes

Dev and packaged differ. `app.isPackaged` is `false` when you run `electron .` and `true` inside the install:

```js
if (app.isPackaged) {
  window.loadFile(path.join(__dirname, "..", "dist", "index.html"));
} else {
  window.loadURL(process.env.VITE_DEV_SERVER_URL || "http://localhost:5173");
}
```

`__dirname` for a packaged app points **inside** `resources/app.asar`, so `..` walks out to `resources/`, then into `dist/`. As long as `dist/**` is in `files`, it works.

---

## 5. Step 4 — the `build` block in `package.json`

```json
"build": {
  "appId": "com.conduktor.kafkaops",
  "productName": "Kafka Operations",
  "directories": { "output": "release" },
  "files": ["dist/**/*", "electron/**/*", "build/icon.png", "package.json"],
  "asarUnpack": ["build/icon.png"],
  "extraResources": [
    { "from": "backend/target/kafka-operations-service-0.1.0.jar",
      "to": "backend/kafka-operations-service.jar" }
  ],
  "win": { "target": ["nsis"], "icon": "build/icon.ico" },
  "nsis": {
    "oneClick": false,
    "allowToChangeInstallationDirectory": true,
    "createDesktopShortcut": true,
    "installerIcon": "build/icon.ico",
    "uninstallerIcon": "build/icon.ico",
    "installerHeaderIcon": "build/icon.ico"
  }
}
```

Field by field:

- **`appId`** — reverse-DNS identity. Used by Windows for the install registration and by Electron for `%APPDATA%\<name>` folders.
- **`productName`** — the display name: window title, Start-menu entry, exe name (`Kafka Operations.exe`).
- **`directories.output`** — where artifacts land (`release/`).
- **`files`** — **allow-list**. Only these go into `app.asar`. Sources, `node_modules` dev deps, and `scripts/` are excluded automatically. Notice `build/icon.png` is explicit — an unlisted file simply won't exist in the package.
- **`asarUnpack`** — pulls a file out of `app.asar` into `app.asar.unpacked/`. Use it for things the OS or other tools must read from a real path (icons loaded by the window, native `.node` binaries, child-process executables).
- **`extraResources`** — copies external files into `resources/` (next to `app.asar`, **not** inside it). This is how the Spring Boot jar gets shipped, and is why the main process reads it from `process.resourcesPath`.
- **`win.target: "nsis"`** — an NSIS installer. Other options: `"portable"` (single self-contained exe), `"msi"`, `"zip"`.
- **`nsis.oneClick: false`** — show a real wizard with a directory chooser instead of silent install.
- **the three icon fields** — installer window, the entry in Add/Remove Programs, and the header banner.

---

## 6. Step 5 — the icon

electron-builder wants `build/icon.ico` for Windows (and `build/icon.png` 512×512+ for Linux/macOS). Your source was `icon/american.png` at 256×256.

Windows `.ico` is a container holding several sizes (16/24/32/48/64/128/256) so Explorer, the taskbar, and alt-tab each pick a crisp one. `scripts/make-icon.ps1` builds it with `System.Drawing`:

1. Load the PNG.
2. For each size: draw it onto a resized bitmap, save each as PNG bytes.
3. Write the ICO header (`0,0,1,0`), then one 16-byte directory entry per image, then the image payloads — PNG-compressed entries are valid for ICO since Vista.

```powershell
npm run icon:build    # -> build/icon.png + build/icon.ico
```

How you know it worked: `electron-builder` stops printing _"default Electron icon is used"_.

Verify programmatically:

```powershell
Add-Type -AssemblyName System.Drawing
[System.Drawing.Icon]::ExtractAssociatedIcon("$PWD\release\win-unpacked\Kafka Operations.exe").ToBitmap().Save("check.png")
```

---

## 7. Step 6 — ship and manage a backend process

The app talks to `http://localhost:38417`. On a friend's machine nothing is running there. So `main.cjs` owns the jar's lifetime.

### 7a. Find Java reliably — do **not** rely on shell

The first attempt was:

```js
spawn("java", ["-jar", jar], { shell: true }); // ❌ looks fine, fails silently
```

With `shell: true`, Node hands the string to `cmd.exe`. `spawn` still succeeds (cmd starts), so there's no error — but Java never appears. This was caught only by actually checking for a running JVM.

The working approach resolves an **absolute path** to `java.exe`:

```js
const resolveJava = () => {
  const candidates = [];
  if (process.env.JAVA_HOME)
    candidates.push(path.join(process.env.JAVA_HOME, "bin", "java.exe"));
  for (const dir of (process.env.PATH || "").split(path.delimiter))
    candidates.push(path.join(dir, "java.exe"));
  // JRE/JDK installers write JavaHome into the registry
  for (const root of [
    "JavaSoft\\Java Runtime Environment",
    "JavaSoft\\Java Development Kit",
  ]) {
    const out = execFileSync(
      "reg",
      ["query", `HKLM\\SOFTWARE\\${root}`, "/s", "/v", "JavaHome"],
      { encoding: "utf8" },
    );
    for (const m of out.matchAll(/JavaHome\s+REG_SZ\s+(.+)/g))
      candidates.push(path.join(m[1].trim(), "bin", "java.exe"));
  }
  return (
    candidates.find((c) => {
      try {
        return fs.statSync(c).isFile();
      } catch {
        return false;
      }
    }) || null
  );
};
```

Three fallbacks because GUI apps launched from Explorer get the environment from the Windows shell, which may differ from your terminal.

### 7b. Wait for readiness, not for the process

A process existing ≠ the server accepting requests. Spring Boot needs ~4 s. Poll the health endpoint:

```js
const backendIsUp = () =>
  new Promise((resolve) => {
    const req = http.get(
      "http://127.0.0.1:38417/actuator/health",
      { timeout: 1500 },
      (res) => {
        res.resume();
        resolve(res.statusCode === 200);
      },
    );
    req.on("timeout", () => {
      req.destroy();
      resolve(false);
    });
    req.on("error", () => resolve(false));
  });
```

### 7c. Don't double-start

If the service is already up (e.g. you have `mvn spring-boot:run` running), reuse it:

```js
if (await backendIsUp()) return true; // reuse existing backend
```

### 7d. Kill the whole tree on exit

`child.kill()` on Windows kills `cmd.exe` and orphans `java.exe`, which keeps port 38417 hostage forever. Use `taskkill /T` (tree) `/F` (force):

```js
spawn("taskkill", ["/pid", String(child.pid), "/T", "/F"], {
  windowsHide: true,
  stdio: "ignore",
});
```

Hook it to every exit path:

```js
app.on("before-quit", () => {
  shuttingDown = true;
  stopBackend();
});
process.on("exit", stopBackend);
process.on("SIGINT", () => {
  stopBackend();
  process.exit(0);
});
process.on("SIGTERM", () => {
  stopBackend();
  process.exit(0);
});
```

### 7e. Never let startup throw silently

An unhandled rejection inside `app.whenReady().then(async …)` aborts the whole startup with **no visible error**. During this work that looked like "the app launches, then nothing happens" and cost significant time. Always:

```js
await startBackend().catch((error) =>
  trace(`Backend startup failed: ${error.message}`),
);
```

### 7f. Give yourself a log

```js
const logFile = () => path.join(app.getPath("userData"), "backend.log");
```

`app.getPath('userData')` → `%APPDATA%\<app name>`. When a friend says "it doesn't work", this file tells you why in one line.

### 7g. Single-instance lock

Two copies = two JVMs = one port conflict:

```js
if (!app.requestSingleInstanceLock()) app.quit();
```

---

## 8. Step 7 — build and inspect

```powershell
npm run backend:build   # backend/target/kafka-operations-service-0.1.0.jar
npm run dist:win        # npm run build && electron-builder --win nsis
```

Artifacts:

| Path                                       | Purpose                                                  |
| ------------------------------------------ | -------------------------------------------------------- |
| `release\Kafka Operations Setup 0.1.0.exe` | the installer you send                                   |
| `release\win-unpacked\`                    | portable folder — run `Kafka Operations.exe`, no install |
| `release\*.blockmap`                       | delta-update metadata (ignorable)                        |

**Read the installer's size.** 137 MB ≈ Electron (~120 MB) + jar (~43 MB compressed) + frontend. A 3 MB installer means `files`/`extraResources` silently matched nothing.

---

## 9. How to verify without a friend

Never say "should work". Check it:

```powershell
# 1. Is anything already on the port?
Test-NetConnection 127.0.0.1 -Port 38417 -InformationLevel Quiet

# 2. Launch and watch for the JVM
Start-Process "release\win-unpacked\Kafka Operations.exe"
Start-Sleep 8
Get-CimInstance Win32_Process -Filter "Name='java.exe'" |
  Where-Object { $_.CommandLine -like '*kafka-operations-service.jar*' }

# 3. Is it actually healthy?
(Invoke-WebRequest http://127.0.0.1:38417/actuator/health -UseBasicParsing).Content   # {"status":"UP"}

# 4. Close it, then confirm nothing survives
Get-Process "Kafka Operations" | Stop-Process
Get-CimInstance Win32_Process -Filter "Name='java.exe'" | Where-Object { $_.CommandLine -like '*kafka*' }   # empty
```

Results from this project: ready in 4 s, health `UP`, and **zero** JVMs and a free port after close.

Also read the app's own log:

```powershell
Get-Content "$env:APPDATA\kafkaenterprisemoniter\backend.log"
```

---

## 10. Traps that cost time here (read before your next project)

1. **`ELECTRON_RUN_AS_NODE=1` in the environment** — makes Electron run as plain Node, so `app` is `undefined`. Symptom: `Cannot read properties of undefined (reading 'whenReady')`. Check with `Get-ChildItem Env:ELECTRON*` and `Remove-Item Env:ELECTRON_RUN_AS_NODE`.
2. **`EBUSY: resource busy or locked, unlink app.asar`** — Windows Defender or an indexer holds a transient lock on the freshly written `app.asar`. Fix: make sure no app copy is running, delete `release/`, wait ~2 s, rebuild. Building to a different output dir (`--config.directories.output=release-tmp`) sidesteps it entirely.
3. **A dev server on your port hides the spawn logic** — the "reuse if already up" branch means the packaged app correctly starts _nothing_. To test the spawn path, stop the dev backend first.
4. **`%APPDATA%` folder name is `name`, not `productName`** — this app logs to `%APPDATA%\kafkaenterprisemoniter\` (the `name` field), even though the exe is "Kafka Operations". Look in the right folder.
5. **Unlisted files don't exist** — `build/icon.png` had to be added to `files`, otherwise `loadImage` warns `Failed to load image from path ...app.asar\build\icon.png`.
6. **`const` used before its declaration** — helpers must be declared above the functions that call them (TDZ), same as normal JS, but it bites harder in a 170-line main process.

---

## 11. Windows-specific sharing realities

- **Unsigned = SmartScreen warning.** Your friends see _"Windows protected your PC"_; they click _More info → Run anyway_. To remove it you need an Authenticode certificate (OV/EV, ~$100–400/yr) plus `win.signtoolOptions`. Not worth it for sharing with friends.
- **Embedding a JRE (if you ever change your mind):** create a trimmed runtime with `jlink --add-modules java.base,java.logging,... --output runtime`, drop it in `extraResources`, and spawn `<resources>/runtime/bin/java.exe` instead of `resolveJava()`. That adds ~50 MB and removes the Java prerequisite.
- **Portability:** send the installer, or zip `release\win-unpacked\` for a no-install version.

---

## 12. The reusable recipe

Any Electron app, same six steps:

1. `"main": "electron/main.cjs"` in `package.json`.
2. `base: './'` in the bundler config.
3. Two renderer modes driven by `app.isPackaged`.
4. A `build` block: `appId`, `productName`, `files`, `win.icon`, `nsis`.
5. Child processes: absolute executable paths, health polling, `taskkill /T /F`, logs under `userData`.
6. **Run the packaged exe and inspect it** — process list, health endpoint, after-close cleanup, log file.

```powershell
npm install -D electron-builder
npm run icon:build
npm run backend:build
npm run dist:win
Test-NetConnection 127.0.0.1 -Port 38417 -InformationLevel Quiet
```

---

## Debugging quick reference

| Symptom                                                 | Likely cause                                        | Fix                                        |
| ------------------------------------------------------- | --------------------------------------------------- | ------------------------------------------ |
| Blank white window, no errors                           | Vite `base: '/'`                                    | `base: './'`                               |
| `Application entry file ... does not exist`             | no `main`                                           | add `"main": "electron/main.cjs"`          |
| `app` is undefined                                      | `ELECTRON_RUN_AS_NODE=1`                            | unset the env var                          |
| `app.asar` is inside unpacked tree but app won't launch | file missing from `files`                           | add it to `files` or `extraResources`      |
| Backend never starts, no error                          | `shell: true` hid the failure / unhandled rejection | absolute `java.exe` path + `.catch()`      |
| Port 38417 stuck after closing                         | `child.kill()` doesn't kill tree                    | `taskkill /T /F`                           |
| `EBUSY ... app.asar`                                    | lingering lock on previous build                    | delete `release/`, wait, rebuild           |
| Huge installer with no jar                              | `extraResources.from` path wrong                    | verify `backend/target/*.jar` exists first |
