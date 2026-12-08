QuantVista 个人微信连接 · Windows

登录与绑定
----------
1. 在 QuantVista 打开要连接的沙盒账户，点“设置”“配置个人微信”，
   然后点“刷新登录二维码”。首次使用需要联网。QuantVista 自动
   下载并校验 Node.js、固定版本的 OpenClaw 和腾讯官方微信插件，
   配置并启动供本应用使用的本机网关。准备期间可以取消，失败后可重试。
2. 使用本人手机微信的“扫一扫”扫描页面中的二维码并确认登录。
   如微信显示数字验证码，在同一页输入并提交。
3. 页面显示“微信已绑定”后，即可在手机与 ClawBot 的私聊发送沙盒指令。
   若页面提示需要确认账户，请在 ClawBot 私聊发送本页显示的「绑定 编号」，
   再刷新微信状态。如果短时绑定码过期，点“生成新绑定码”。

已有 OpenClaw 连接
------------------
已经使用自己的 OpenClaw 网关连接微信时，可以打开“已有 OpenClaw
连接的高级选项”。如需在已有网关重新配置本插件，解压连接插件并将
以下命令中的两个路径分别替换为包含 package.json 的解压目录和页面
显示的连接文件路径。解压目录供已有网关加载插件。

   openclaw plugins install "解压目录" --link
   openclaw config set plugins.entries.quantvista-weixin.hooks.allowConversationAccess true
   openclaw config set plugins.entries.quantvista-weixin.config.connectionFile "连接文件路径"
   openclaw gateway restart

回到页面生成绑定码，按上面的第 3 步确认连接。

日常使用
--------
在同一个 ClawBot 私聊直接发送「看看我的自选和持仓」。
发送模拟委托时，收到注明股数、限价和确认编号的回执后，可按回执
回复「确认 编号」，使用回执中的完整编号。委托仍按桌面沙盒的规则和风控执行。
在桌面勾选“接收微信通知”并保存，之后的模拟成交通知发到此私聊。
“最近通知”显示发送结果。QuantVista 与 Gateway 均需保持运行。

腾讯发送需要私聊的会话上下文。如果扫码授权或会话上下文失效，
在设置中点“重新扫码登录”，使用原来绑定的微信扫码。然后在同一个
ClawBot 私聊发送「看看我的自选」，刷新腾讯渠道会话。
发送和本机送达确认之间如果遇到进程中断，同一通知可能重复抵达。
换微信账号、换沙盒账户或停止微信访问时，可在 QuantVista 点
“撤销微信连接”。切换沙盒后，请在新账户中完成绑定。

来源
----
腾讯官方插件 https://github.com/Tencent/openclaw-weixin/tree/v2.4.10
OpenClaw https://github.com/openclaw/openclaw/tree/v2026.12.3
