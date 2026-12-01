const { contextBridge, ipcRenderer } = require('electron')

contextBridge.exposeInMainWorld('desktop', {
  platform: process.platform,
  isDesktop: true,
  profiles: {
    load: () => ipcRenderer.invoke('profiles:load'),
    save: (profiles) => ipcRenderer.invoke('profiles:save', profiles),
  },
})
