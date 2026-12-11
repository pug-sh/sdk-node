const PREFIX = '[Pug SDK]'

const safeConsole =
  (method: 'info' | 'warn' | 'error') =>
  (msg: string, ...args: unknown[]): void => {
    if (typeof console !== 'undefined' && typeof console[method] === 'function') {
      console[method](`${PREFIX} ${msg}`, ...args)
    }
  }

export const log = {
  info: safeConsole('info'),
  warn: safeConsole('warn'),
  error: safeConsole('error'),
}
