export function Notice({message,detail}:{message:string;detail?:string}) {
  return <div role="status" className="notice">
    <p>{message}</p>
    {detail && <details><summary>查看诊断</summary><pre>{detail}</pre></details>}
  </div>
}
