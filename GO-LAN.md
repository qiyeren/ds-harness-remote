# DSH Go 局域网优先 / LAN-first DSH Go

这是基于上游 `v0.6.12` 的非官方桌面插件分支，不是手机安装包或新的中继服务。使用本分支的 GitHub 根包，而非上游默认分支或 npm 发行版。插件标识与上游相同，请勿同时加载两份。

## 使用

1. 在桌面端启用 Remote 主机，保留手机上已有的 Remote 登录和配对。打开插件设置中的「局域网直连」，选择手机所在的可信私网网卡。此功能默认关闭，不会修改防火墙。
2. 仅在手机和电脑同一子网时生成配对链接，私下传给自己的手机，在 Go 的配对入口粘贴，核对编号再确认。链接五分钟内有效，只能使用一次。编号仅用于核对，不是凭据。不要公开链接、二维码或授权文件。
3. 从「配对电脑」入口打开会话。在支持合并主机的客户端上，直连不可达时可回退到已登录、在线且电脑公钥完全匹配的 Remote。返回局域网时不强制踢掉健康中继；重新进入电脑可再次优先直连。地址改变时需重选网卡，必要时更新手机配对。

## 边界

- 仅在所选私有 IPv4 地址监听，限制同子网来源，使用加密、独立设备授权和受限的会话接口。不对外代理桌面 Web 服务。只在可信网络上开启，不要做公网端口转发。
- 手机可以查看和操作会话、处理审批、接收实时输出、查看会话附件，以及使用桌面已配置的思考翻译。请仅授权本人可信设备。直连不继承中继的终端、凭据和插件管理权限。要彻底移除设备，请分别撤销直连和 Remote 授权。
- 直连按协商压缩大帧，为实时消息让出传输机会。中继连接共享保守的发送预算（每台服务器每秒 288 KiB，突发 128 KiB），适合低带宽上行；高速中继上的批量传输可能变慢。聊天首屏缩小，历史仍可向前翻页。

## Distribution and verification

Use the repository root at this branch as the Desktop plugin. The prebuilt GitHub entries are committed. The LAN modules live in `packages/plugin/go-lan/`. This fork maintains an overlay against the release bundles, **not** a full port of these changes to upstream TypeScript. After bundling, the build applies `packages/plugin/scripts/go-lan.patch` using Git. Rebase and retest the overlay before moving to another upstream version.

Run from a checkout with Node.js 24 and Git. The following checks use synthetic data, not a production account. The benchmark is optional; its timing is not a device guarantee.

```sh
node --test packages/plugin/test/*.node.mjs
node packages/plugin/test/lan-latency.bench.mjs
```

For an upstream source rebuild, follow the [contribution guide](.github/CONTRIBUTING.md), then verify both bundles and run the tests above. To revert, disable LAN on the desktop and switch back to the original distribution. No phone or server modification is required.
