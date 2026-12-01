const { app, BrowserWindow, ipcMain, safeStorage } = require('electron')
const fs = require('node:fs')
const path = require('node:path')
const http = require('node:http')
const { spawn, execFileSync } = require('node:child_process')

const BACKEND_PORT = 38417
const BACKEND_HEALTH_URL = `http://127.0.0.1:${BACKEND_PORT}/actuator/health`
const BACKEND_JAR = app.isPackaged
  ? path.join(process.resourcesPath, 'backend', 'kafka-operations-service.jar')
  : path.join(__dirname, '..', 'backend', 'target', 'kafka-operations-service-0.1.0.jar')

let backendProcess = null
let shuttingDown = false

const profileStore = () => path.join(app.getPath('userData'), 'kafka-connection-profiles.enc')
const logFile = () => path.join(app.getPath('userData'), 'backend.log')
const appendLog = (chunk) => {
  try { fs.appendFileSync(logFile(), chunk) } catch { /* logging must never break startup */ }
}
const trace = (message) => appendLog(`[${new Date().toISOString()}] ${message}\n`)

ipcMain.handle('profiles:load', () => {
  const file = profileStore()
  if (!fs.existsSync(file) || !safeStorage.isEncryptionAvailable()) return []
  try {
    return JSON.parse(safeStorage.decryptString(fs.readFileSync(file)))
  } catch {
    return []
  }
})

ipcMain.handle('profiles:save', (_event, profiles) => {
  if (!safeStorage.isEncryptionAvailable()) throw new Error('OS secure storage is unavailable')
  const encrypted = safeStorage.encryptString(JSON.stringify(profiles))
  fs.writeFileSync(profileStore(), encrypted)
  return true
})

// Locate a Java 21+ runtime: JAVA_HOME, then PATH, then the registry where the JRE installer registers itself.
const resolveJava = () => {
  const executable = process.platform === 'win32' ? 'java.exe' : 'java'
  const candidates = []
  if (process.env.JAVA_HOME) candidates.push(path.join(process.env.JAVA_HOME, 'bin', executable))
  for (const directory of (process.env.PATH || '').split(path.delimiter)) {
    if (directory) candidates.push(path.join(directory.replace(/^"|"$/g, ''), executable))
  }
  if (process.platform === 'win32') {
    const roots = ['JavaSoft\\Java Runtime Environment', 'JavaSoft\\Java Development Kit', 'JavaSoft\\JRE']
    for (const root of roots) {
      try {
        const output = execFileSync('reg', ['query', `HKLM\\SOFTWARE\\${root}`, '/s', '/v', 'JavaHome'], {
          encoding: 'utf8', windowsHide: true, stdio: ['ignore', 'pipe', 'ignore'],
        })
        for (const match of output.matchAll(/JavaHome\s+REG_SZ\s+(.+)/g)) candidates.push(path.join(match[1].trim(), 'bin', executable))
      } catch { /* key absent */ }
    }
  }
  return candidates.find((candidate) => { try { return fs.statSync(candidate).isFile() } catch { return false } }) || null
}

const backendIsUp = () => new Promise((resolve) => {
  const request = http.get(BACKEND_HEALTH_URL, { timeout: 1500 }, (response) => {
    response.resume()
    resolve(response.statusCode === 200)
  })
  request.on('timeout', () => { request.destroy(); resolve(false) })
  request.on('error', () => resolve(false))
})

const waitForBackend = async (timeoutMs = 60000) => {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (shuttingDown) return false
    if (await backendIsUp()) return true
    await new Promise((resolve) => setTimeout(resolve, 500))
  }
  return false
}

const startBackend = async () => {
  trace(`Checking port ${BACKEND_PORT}`)
  if (await backendIsUp()) {
    // A service is already listening (for example `mvn spring-boot:run`); reuse it.
    trace(`Port ${BACKEND_PORT} already serving, reusing existing backend`)
    return true
  }
  if (!fs.existsSync(BACKEND_JAR)) {
    trace(`Backend jar missing at ${BACKEND_JAR}`)
    return false
  }
  const java = resolveJava()
  if (!java) {
    trace('No Java runtime found (JAVA_HOME / PATH / registry). Java 21+ is required.')
    return false
  }
  trace(`Starting backend: ${java} -jar ${BACKEND_JAR}`)
  backendProcess = spawn(java, ['-jar', BACKEND_JAR], {
    cwd: path.dirname(BACKEND_JAR),
    windowsHide: true,
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, SERVER_PORT: String(BACKEND_PORT) },
  })
  backendProcess.stdout.on('data', appendLog)
  backendProcess.stderr.on('data', appendLog)
  backendProcess.on('error', (error) => trace(`Failed to launch java: ${error.message}`))
  backendProcess.on('exit', (code) => {
    trace(`Backend exited with code ${code}`)
    backendProcess = null
  })
  const ready = await waitForBackend()
  trace(ready ? 'Backend is healthy' : 'Backend did not become healthy in time')
  return ready
}

const stopBackend = () => {
  const process_ = backendProcess
  if (!process_ || process_.exitCode !== null) return
  backendProcess = null
  if (process.platform === 'win32') {
    // java -jar via shell spawns cmd.exe + java.exe; kill the whole tree so no orphan JVM survives.
    spawn('taskkill', ['/pid', String(process_.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' })
  } else {
    process_.kill('SIGTERM')
  }
}

const createWindow = () => {
  const window = new BrowserWindow({
    width: 1440,
    height: 980,
    minWidth: 1120,
    minHeight: 720,
    backgroundColor: '#101416',
    titleBarStyle: 'hiddenInset',
    // Windows takes the icon from the exe; this covers the dev run and non-Windows.
    icon: path.join(__dirname, '..', 'build', 'icon.png'),
    webPreferences: {
      preload: path.join(__dirname, 'preload.cjs'),
      contextIsolation: true,
      nodeIntegration: false,
    },
  })
  // Packaged build loads the bundled files; development loads the Vite dev server.
  if (app.isPackaged) {
    window.loadFile(path.join(__dirname, '..', 'dist', 'index.html'))
  } else {
    window.loadURL(process.env.VITE_DEV_SERVER_URL || 'http://localhost:5173')
  }
}

// Single instance: a second launch must not start a second backend or JVM.
if (!app.requestSingleInstanceLock()) {
  app.quit()
} else {
  app.on('second-instance', () => {
    const [window] = BrowserWindow.getAllWindows()
    if (window) { if (window.isMinimized()) window.restore(); window.focus() }
  })

  app.whenReady().then(async () => {
    createWindow()
    // Must never reject: an unhandled rejection here would abort startup silently.
    await startBackend().catch((error) => trace(`Backend startup failed: ${error && error.message}`))
    app.on('activate', () => { if (BrowserWindow.getAllWindows().length === 0) createWindow() })
  })
}

app.on('before-quit', () => { shuttingDown = true; stopBackend() })
// Covers a killed parent, a crash, and a log-off so the JVM never outlives the app.
process.on('exit', stopBackend)
process.on('SIGINT', () => { stopBackend(); process.exit(0) })
process.on('SIGTERM', () => { stopBackend(); process.exit(0) })
app.on('window-all-closed', () => { if (process.platform !== 'darwin') app.quit() })
