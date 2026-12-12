declare module '*static/js/terminal/command.js' {
  export function retryCommandKey(intent:string, body:Record<string,unknown>):string
  export function completeCommandIntent(intent:string, body:Record<string,unknown>):void
}
