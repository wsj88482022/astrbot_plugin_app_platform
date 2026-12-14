# 伴联插件市场上架清单

## 目标

让用户在 AstrBot 插件市场搜索「伴联 App 平台」，安装后：

1. 插件自动向伴联云登记；
2. AstrBot 日志打印 6 位配对码；
3. 用户在伴联 App 输入配对码；
4. 用户接入自己的 Bot。

不需要开发者手动注册 Bot 或生成绑定码。

## 上架前必须准备

- [ ] GitHub 公共仓库，仓库根目录直接是插件文件：
  - `main.py`
  - `app_platform/`
  - `metadata.yaml`
  - `README.md`
  - `requirements.txt`
  - `logo.png`
- [ ] 仓库名建议：`astrbot_plugin_app_platform`
- [ ] AstrBot Cloud 账号：https://cloud.astrbot.app
- [ ] 公开的伴联云地址（HTTPS）
- [ ] 插件 ZIP 小于 16MB
- [ ] 隐私政策与数据说明
- [ ] 安装说明：`cloud_url`、`cloud_jwt_secret`、`public_url`

## 推荐仓库结构

```text
astrbot_plugin_app_platform/
├─ main.py
├─ app_platform/
│  ├─ __init__.py
│  ├─ server.py
│  ├─ store.py
│  └─ health.py
├─ metadata.yaml
├─ README.md
├─ requirements.txt
├─ logo.png
└─ .gitignore
```

不要提交：

- `__pycache__`
- `.git`
- `tests/`
- 本地数据库
- 测试密钥
- 本地 `data_dev/`

## 提交流程

1. 在 GitHub 创建公共仓库并推送以上文件；
2. 登录 `https://cloud.astrbot.app`；
3. 打开插件发布页；
4. 填写：
   - 插件名称：伴联 App 平台
   - 仓库地址
   - 作者
   - 简介
   - 标签
5. 提交审核；
6. 审核通过后，在 AstrBot 插件市场搜索安装。

## 目前还缺的产品条件

- 公网 HTTPS 云地址（现在是 `http://47.104.142.247`）
- 每 Bot 独立密钥，不能继续共享 JWT 密钥
- 用户自助配对后，AstrBot 能被用户手机访问（当前是直连 IP）
- 更完整的安装文档
- 隐私政策/数据删除说明

## 结论

插件代码已经具备「自助登记 + 打印配对码」能力，可以准备上架；
但正式公开前，建议先把公网 HTTPS 和每 Bot 独立密钥做完，否则用户安装后仍可能接不上。
