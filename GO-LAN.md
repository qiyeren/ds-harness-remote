# DSH Go 局域网优先 / LAN-first DSH Go

这是基于上游 `v0.6.12` 的非官方桌面插件分支，不是手机安装包或新的中继服务。使用本分支的 GitHub 根包，而非上游默认分支或 npm 发行版。插件标识与上游相同，请勿同时加载两份。

## 使用

1. 在桌面端启用 Remote 主机，保留手机上已有的 Remote 登录和配对。打开插件设置中的「局域网直连」，选择手机所在的可信私网网卡。此功能默认关闭，不会修改防火墙。
2. 仅在手机和电脑同一子网时生成配对链接，私下传给自己的手机，在 Go 的配对入口粘贴，核对编号再确认。链接五分钟内有效，只能使用一次。编号仅用于核对，不是凭据。不要公开链接、二维码或授权文件。
3. 从「配对电脑」入口打开会话。在支持合并主机的客户端上，直连不可达时可回退到已登录、在线且电脑公钥完全匹配的 Remote。返回局域网时不强制踢掉健康中继；重新进入电脑可再次优先直连。地址改变时需重选网卡，必要时更新手机配对。

## 额外只读目录 / Additional read-only folders (lan.5)

默认不添加任何目录。在桌面 Remote 设置的「局域网直连」下添加可信目录的绝对路径。直连和中继均可通过会话中的文件链接读取该目录及其子目录中的常见文档和图片，包括 Markdown、PDF、Office 文件。只选择可以与所有授权设备共享的目录。预览效果取决于客户端和宿主支持。

额外授权不提供目录浏览、搜索、监听或写入。移除后新请求不再使用该授权；原有工作区、用户主目录等访问规则不变。已下载的副本不会被收回。

No extra folders are granted by default. Manage trusted folders locally in Remote → LAN direct connection. Grants cover supported document and image links on both transports for all authorized devices. They do not grant browsing or write access. Removing a grant does not revoke existing workspace permissions or downloaded copies.

## 边界

- **升级前检查设备**：从 `0.6.12+lan.4` 起，所有已配对及新配对的直连设备自动获得 Remote 业务权限，不用重新配对。包括目标管理、工作区文件、设置、凭据操作和插件管理等；终端仍须桌面开启并校验所属设备。请先撤销不再信任的设备。直连授权独立于中继账号，彻底移除设备需分别撤销两边授权。
- 仅监听所选私有 IPv4，限制同子网来源，使用加密和设备认证。不对外代理桌面 Web 服务，不要做公网端口转发。共用业务处理不等于所有专用协议均相同：直连二进制上传单次请求上限为 8 MiB；外部代理、会话迁移等仍取决于客户端和传输支持。
- 直连按协商压缩大帧，为实时消息让出传输机会。中继连接共享保守的发送预算（每台服务器每秒 288 KiB，突发 128 KiB），适合低带宽上行；高速中继上的批量传输可能变慢。聊天首屏缩小，历史仍可向前翻页。

## Distribution and verification

**Before upgrading to lan.4**, revoke untrusted LAN pairings. Both existing and new paired devices receive Remote business access, including goal management, files, settings, credentials and plugin operations, subject to host policy. Terminal access requires the host switch and device ownership. LAN trust is independent of account membership. Binary uploads are limited to 8 MiB per request; dedicated transport features may differ.

Use the repository root at this branch as the Desktop plugin. The prebuilt GitHub entries are committed. The LAN modules live in `packages/plugin/go-lan/`. This fork maintains an overlay against the release bundles, **not** a full port of these changes to upstream TypeScript. After bundling, the build applies `packages/plugin/scripts/go-lan.patch` using Git. Rebase and retest the overlay before moving to another upstream version.

Run from a checkout with Node.js 24 and Git. The following checks use synthetic data, not a production account. The benchmark is optional; its timing is not a device guarantee.

```sh
node --test packages/plugin/test/*.node.mjs
node packages/plugin/test/lan-latency.bench.mjs
```

For an upstream source rebuild, follow the [contribution guide](.github/CONTRIBUTING.md), then verify both bundles and run the tests above. To revert, disable LAN on the desktop and switch back to the original distribution. No phone or server modification is required.
