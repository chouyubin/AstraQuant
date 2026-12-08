# Windows 本地构建与验证

## 标准版覆盖升级验收

普通标准包的 `build_setup.py` 在编译 Setup 前运行 `verify_used_profile_upgrade.py`。它自动选择已有发布记录的上一个标准包。独立构建机应先准备上一发行版原始包目录，然后用 `--upgrade-from <绝对路径>` 明确指定升级来源。该目录包含原始 EXE、构建清单、许可证及配套环境记录。首次发布走无历史版本分支；后续发布应核对回执中的实际新旧构建编号及两个场景的通过记录。

门禁在独立测试目录安装旧程序，并通过旧程序归档内的代码生成两类使用过的账户。一类启用独立沙盒、自选、微信连接及该版本支持的盘口配置；另一类保留已装配的 Paper 账户、同址沙盒以及微信持久扩展资料。用候选程序升级后核对程序回滚副本、备份回执及持久资料，再把备份恢复到原测试位置核对内容。任一场景失败会终止标准安装包发布。

后续功能引入新的持久资料时，应同步扩展 `scripts/seed_upgrade_compatibility.py` 和恢复断言。新资料应明确属于需保留的业务数据、可重建缓存，还是独立迁移时需要重新授权的连接资料。诊断仅使用固定原因码，支持记录不写入用户路径、账户标识、密钥或数据库正文。

## 当前集成源码的 portable 开发构建

在源码根运行 `./packaging/build_windows.ps1 -Development`，默认使用项目 `.venv/Scripts/python.exe` 和已安装依赖。该入口直接读取当前 `src`、`vendor`，依照 `release-sources.json` 检查完整性与常见秘密字面量，不创建源码副本。静态资源按声明逐文件打包，输出、工作目录、临时文件和缓存统一复用 `build/portable-development`。

完成后使用 `build/portable-development/portable/QuantVista-Simulation-x64.exe`。`development-state.json` 与 portable 内的 `development-build.json` 记录本次是否完成；失败会撤销旧成功状态，`build.log` 保留本次编译诊断。未知目录、链接或不匹配的开发标记会被拒绝；此入口不清理或覆盖时间戳发布物、安装目录或账户。原 GitCommit/Workspace 冻结构建方式保持不变。

累计开发整合可显式使用 `./packaging/build_windows.ps1 -Development -DevelopmentIncremental`。该模式复用同一目录及 PyInstaller 缓存，保留声明路径完整性、源码文本/JSON与秘密字面量扫描、输出目录保护和构建锁；不生成源码副本或全源内容哈希。构建前后核对文件身份、大小、修改时间等版本元数据，变化时拒绝完成；此检查仅用于开发期间的变化检测，不能当作内容哈希一致或正式发布完整性证明。完成前只读检查包内全部声明 Python 模块与静态资源及必要 MiniRacer 资源，不重复执行原运行时探针或启动软件。`DevelopmentIncremental` 不能单独用于正式发布；普通 Development、GitCommit/Workspace 行为不变，开发入口不构建 Setup。

开发包包含许可文件，不包含账户或凭据；构建不会启动程序。再次编译复用同一输出，因此不应将该目录作为已安装或冻结发布物使用。原桌面账户选择仍是显式启动 EXE 后的使用入口。资源加载检查只验证包内依赖，不代表原生交互或 UAT；开发包也不等于 Inno Setup 安装包。

### 从已完成开发包准备原安装输入

今后的开发构建会在原两份开发状态中同时保存构建 ID、构建开始时的 Git 基线 revision、声明源码是否存在未提交修改、许可文件 SHA-256，以及构建环境的发行包名称/版本。Git revision 仅是工作区基线，明确标记 `WORKSPACE_BASE_REVISION_NOT_CONTENT_IDENTITY`，不能代表未提交源码内容；增量模式继续不生成全源哈希。环境记录不含 pip 来源 URL、环境变量、账户或配置值。

完成必要的开发构建后，显式选择同一个已完成目录，执行：

```powershell
$package = Join-Path (Get-Location).Path 'build/portable-development/portable'
./packaging/build_windows.ps1 -PrepareDevelopmentPackage -PackageDirectory $package
```

底层同一准备入口为 `./.venv/Scripts/python.exe -B packaging/build_development.py --root (Get-Location).Path --prepare-package "$package"`。PowerShell 包装的执行仍受本机签名与应用控制策略约束。

此命令只准备原安装器需要的 `build-manifest.json` 与可选环境伴随文件 `environment.txt`，不编译、不冻结源码、不启动程序。它要求两份开发状态一致且 COMPLETE，使用其中已保存的构建时 revision/环境，并重新核对现有 EXE 和许可证的哈希；不会读取当前 HEAD 或当前环境来补写旧包。来源仍为 `DEVELOPMENT_WORKSPACE_IN_PLACE`，增量来源及未验收状态原样保留。以后复用目录开始新构建时，先撤销之前可安装清单，防止失败构建留下可误用的成功标记。准备成功后可将 `$package` 交给下文原 `install_portable.ps1` 的新装/升级入口，或作为 Setup 的显式输入。

历史上，2026-10-26 18:38 开发 EXE 因缺少 `build_id`、`source_revision`、`companions`、`environment_snapshot` 被准备入口拒绝。10月27日 06:46 完成的必要累计构建已真实记录这些来源，并准备同目录安装输入；没有给旧二进制回填身份。该候选早于10月27日晚及后续源码改动，不能当作当前最新源码或正式验收通过版本。

现行基线：AQN-PAPER-REQ/2026-10-04。现行目标以[PRD](../docs/product/PRD.md)、[ROADMAP](../docs/planning/ROADMAP.md)、[ACCEPTANCE](../docs/verification/ACCEPTANCE.md)为准。下方构建/安装命令和来源约束继续按当前源码核验；旧运行/验收叙述只解释当时版本。

复用原freeze_source/build_windows/install_portable、发布声明、许可伴随、source/EXE/安装manifest。先源码浏览器点击完整旅程，后冻结、构建、安装并实际原生操作/同账户交易恢复。GitCommit不包含dirty；Workspace只含经审查的声明源；不要因已有EXE就宣称与新工作树/文档一致。

当前桌面关闭退出后端是源码事实；目标要求单后台常驻、前台关闭继续/重连、唤醒/锁屏、自启默认关及强制睡眠后核验。升级/安装还需一致备份、完整研究金融档案、迁移凭据重填/默认STOPPED、防双主及数据保留。此轮只写文档，不重打包。

真实历史五角色Paper闭环允许完成验收，不等自然五天；回放仍REPLAY，安装原生/金融恢复单列。内置专用10次TEST_CALL只属于受控会话，普通MODEL没有累计调用/units门禁；旧退役探针需以当前程序核对，不能误当可用主入口。构建/ARTIFACT_SOURCE_MATCH只证明各自范围，完整USER_PAPER_UAT仍NOT_READY。

## 既有版本与历史记录（按原版本和证据范围读取）

在项目根使用Python3.12项目虚拟环境安装packaging/desktop_requirements.txt与PyInstaller，执行 `./packaging/build_windows.ps1`。默认调用`.venv/Scripts/python.exe`。每次创建唯一的dist/build子目录，冻结源码快照、构建EXE并写出build-manifest.json及environment.txt；不删除先前产物。

默认源码模式仍通过`freeze_source.py`从开始冻结时的完整Git HEAD读取已提交tree/blob，`source_origin=GIT_COMMIT`。工作树未提交修改与未跟踪原型不会进入默认快照；构建期间HEAD前进也不会改变该包的`git_head`。Git模式清单记录的是Git规范字节的SHA-256，不一定等于Windows工作树换行转换后的文件SHA；环境依赖另见environment.txt。

需要验证已经审查的当前工作区时，显式执行 `./packaging/build_windows.ps1 -SourceMode Workspace`。该模式只冻结 `release-sources.json` 明确列出的生产文件，并要求其与实际生产候选集合精确一致；新增未声明文件会拒绝构建。清单记录 `source_origin=WORKSPACE`、发布清单摘要与每个实际冻结文件的SHA-256。有限的常见秘密字面量检查不能代替源码审查；JSON拒绝重复键和非有限数字。两个模式均要求全新输出目标，保持Windows目录句柄直至全部产物写完，不覆盖失败或历史快照。这些机制只约束构建来源与输出，不代表安装、原生窗口、模型或用户验收通过。

构建时，PyInstaller 的模块收集和分析均使用冻结源码及其 `vendor` 目录；进程内临时 `PYTHONPATH` 在该步骤后恢复。构建完成后使用 `.venv/Scripts/python.exe scripts/check_artifact_freshness.py --build-id <实际构建ID>` 核对 EXE、源码摘要、当前完整生产文件集合和许可证。Workspace 以发布清单和实际工作区字节为准，不把未提交文件当作历史提交内容；GitCommit 继续核对提交。缺文件、内容变化或清单不匹配均返回非零；`ARTIFACT_SOURCE_MATCH=PASS` 只表示所检查制品与当前来源一致。

源码入口需要项目包可导入；在已具有setuptools/wheel的项目虚拟环境执行 `.venv/Scripts/python.exe -m pip install --no-index --no-deps --no-build-isolation -e .`。这一步只安装当前工作区，不下载依赖，也不修改全局Python。打包仍使用自己的冻结source目录。

EXE使用原生Win32 WebView2窗口，后端只监听127.0.0.1随机端口，页面仅放行同端口本地资源。关闭主窗口会隐藏到通知区域并保持原ProfileLease与后台服务；单击/双击托盘图标可恢复窗口，托盘菜单和窗口菜单都提供原宿主安全退出。HKCU登录自启由每用户偏好控制，默认关闭；安装器不会开启它。缺Windows WebView2运行时的干净机器尚未验收，不把HTTP成功或本机运行当安装验收。

原生启动失败提示区分 Loader 缺失/无法加载、Runtime 不可用、环境覆盖、浏览器/页面进程失败、页面导航失败、启动超时及缓存目录不可写，并显示稳定诊断码与可用的 HRESULT。提示只显示受控说明，不复制底层异常中的配置值。账户占用提示明确区分关闭窗口和托盘安全退出；打包版的其他 ProfileLease 错误也显示启动提示。

开发验证必须显式设置AQ_NEXT_DATA_DIR到独立目录；默认用户路径为LOCALAPPDATA/AstraQuant-Next。连接配置与密钥绑定在当前Windows用户DPAPI envelope，迁移机器或Windows用户不能假定可解密。新工作台不会凭打开页面就创建模型/交易账户。

当前USER_PAPER_UAT为NOT_READY。源码独立窗口已观察并成功导入隔离快照；研究/接受UI及合成会话已实施，C05核心与界面审查已通过，并完成对应EXE的合成五动作验证；后续恢复模块继续实施。真实数据/AI、OS研究权限、恢复/调度及用户验收待完成。构建成功不自动满足这些条件。旧verify_phase1/verify_real_provider入口现程序强制返回退役/缺少可信服务预算，exit2，无秘密读取或网络；旧实现保留在Git历史，不能以旧EXE存在或固定端口健康检查代替当前验收。

显式工程验证入口：在项目根执行 `.venv/Scripts/python.exe -m aq_next.desktop --validation-session ./build/validation-sessions`。每次在指定父目录创建唯一子profile，保留独立SQLite账本/预算证据。该入口使用固定TEST_SERVER响应、SYNTHETIC数据与虚拟时间，10次TEST_CALL是测试计数，非真实费用额度。只验证研究协议、确定性接受和后续确认机制，不证明真实AI判断或策略有效性。网页不能创建会话、改合成价格/时间或提升真实交易权限；暂停/停止/恢复由界面显式控制。

源码回归使用 `.venv/Scripts/python.exe -m pytest -o addopts='' -q`，界面请求行为使用 `node tests/test_workbench_js.mjs`。独立审查与制品/native/恢复证据分别见docs/verification，不把这些命令退出0直接标为USER_PAPER_UAT通过。

产品Broker/Live/真实提交保持锁定。后续验证与修复沿AUTH-CONTINUOUS-PAPER-001推进，无需逐包授权。

## 旧 PowerShell 便携安装

`./packaging/install_portable.ps1 -PackageDirectory $packageAbsolutePath -InstallDirectory $newInstallAbsolutePath` 是保留的旧入口，接收两个完整绝对路径。它核对固定EXE名称、SHA256和清单，复制EXE、原始清单及可选environment.txt；新包还须核对并保留声明的 `TRADINGAGENTS-LICENSE.txt`，将其哈希记入install-receipt.json。无companion字段的历史包维持原回执形状；Workspace包缺少许可证声明会拒绝安装。新安装不会执行程序、注册自启动或改PATH。该旧脚本未把environment.txt的SHA记入安装回执；此旧证明范围不适用于下述原生Setup。

显式升级使用 `-Upgrade` 并指向已有的受管安装目录。旧安装器先将候选复制到同卷临时目录，再运行候选EXE的原内部升级准备入口：它通过原ProfileLease/Bootstrap、`ProfileBackupHttpService` 与 `ProfileBackupSchedule.prepare_upgrade()` 为默认profile和账户目录中的每个已有profile生成真实备份；可用 `-ProfileDirectory <完整路径>` 增加自定义profile。已运行的后台宿主先走原安全退出协议；任何宿主退出受阻、备份失败/忙、manifest不匹配或仍有旧EXE进程都会中止切换。该脚本及其旧测试和失败证据保留不变。以上是旧脚本合同描述，不代表新Setup继续执行它。

旧脚本的哈希仅证明包内一致性，清单没有发布者签名，environment.txt不在其回执哈希证明范围内。

### 显式包到 Setup 编译入口

使用项目 Python 调用原 Setup 的编译入口，无需执行 PowerShell 包装脚本。以下版本是显式示例标签，不表示包包含该日期的最新源码：

```powershell
$package = Join-Path (Get-Location).Path 'build\portable-development\portable'
$setupOutput = Join-Path (Get-Location).Path 'dist\setup-selected-example'
./.venv/Scripts/python.exe -B packaging/build_setup.py --package-directory $package --output-directory $setupOutput --app-version 0.1.0-dev.example --check-only
./.venv/Scripts/python.exe -B packaging/build_setup.py --package-directory $package --output-directory $setupOutput --app-version 0.1.0-dev.example
```

包目录必须显式选择原开发目录，或本仓库 `dist` 下的已有正式包；输出必须是本仓库 `dist` 下不存在的新目录，不能在包目录内。历史或失败输出均不覆盖，重试需另选新目录。入口只读检查原构建身份和 EXE/许可证绑定，不比较当前源码、不更新原构建时间；报告 `source_freshness=NOT_CHECKED`。正式包需具有原 GIT_COMMIT/WORKSPACE 来源与声明摘要；开发包要求原两份 COMPLETE 状态一致，并继续使用原准备函数，缺构建时来源仍拒绝。开发构建锁覆盖检查、准备与编译，编译输入还保持只读共享句柄，防止途中被覆盖。编译时从同一受控包快照固定manifest、EXE、许可证和environment.txt的SHA-256；可选环境文件缺失时把字面状态 ABSENT 编入Setup，后续出现的文件不会被当作已绑定内容。

`--check-only` 检查包与已存在的编译器，不准备包、不创建输出、不编译。可用 `--iscc 'C:\获准工具路径\ISCC.exe'` 明确选择已有编译器；省略时只检查 PATH 和常规 Inno Setup 6/7 安装位置。缺失返回 `SETUP_ISCC_MISSING` 并提示提供已有获准路径，不下载安装、不修改安全策略。编译器的帮助/版本探测失败、超时或编译非零均返回非零状态；原诊断保留在所选新输出目录的 `setup-build.log`。

入口按 [ISCC 命令行参数](https://jrsoftware.org/ishelp/topic_compilercmdline.htm) 将明确的包目录、输出目录、版本及包身份绑定值传给原 `packaging/setup/quantvista_setup.iss`。只在编译退出0且生成文件通过基本输出检查后，将 `QuantVista-Setup-x64.pending.exe` 发布为 `QuantVista-Setup-x64.exe`，打印 `SETUP_BUILD=COMPLETE`；失败不发布这个最终文件名。该结果仅说明所选包被编译为安装器，不证明源包最新、安装成功、原生交互或用户验收。当前ISS需要构建入口注入已校验的manifest、EXE、许可证及environment SHA/ABSENT；请用 `packaging/build_setup.py` 生成这些绑定值，不把手工输入身份值或独立回执当作发布者签名。

新的 Inno Setup 入口在 PrepareToInstall 单次启动选定包内EXE的 --aqn-internal-native-install，不调用PowerShell。原生模块先重算并核对manifest、EXE、许可证与environment身份，之后才创建目标；未知目标目录拒绝覆盖。升级在目标同父目录复制stage，沿用原候选EXE --aqn-internal-prepare-upgrade 安全退出/Lease/备份owner，再复核旧安装并以同卷、no-clobber目录改名切换。失败保留旧rollback和候选，恢复时仅搬动身份已核实的本事务目录。正式 install-receipt.json 记录新旧build/hash、environment与companion哈希、profile备份引用和确切rollback路径；有限Setup支持回执不包含原始异常、凭据或环境全文。哈希只证明与本次编译绑定值一致，不是发布者签名。卸载只列举包文件，不递归删除用户目录。

2026-10-31 的既有Inno真实编译属于旧PowerShell调用版，不能证明当前原生入口已编译或执行。当前原生Setup尚未运行真实Inno编译、真实新装/升级/卸载或A01/A10；本轮定向合成检查也不构成安装验收，USER_PAPER_UAT 仍为 NOT_READY。

便携安装的 Win32 硬链接检查若无法通过 `Add-Type` 初始化，会在创建目标或升级目录前返回 `INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE`，列出 PowerShell 语言模式、错误标识及异常类型。应根据该诊断检查编译器与应用控制记录，使用获准的安装环境；不通过关闭安全策略或省略硬链接检查继续安装。

本机PowerShell7/Windows PowerShell5.1共24项功能测试通过；两项独立实证缺陷修复后获独立静态接受，独立动态复验因平台限制未运行，不能写成独立动态PASS。BUILD005已复制至全新目录并从该路径观察原生窗口，完成一次合成BUY研究/接受/确认和暂停。此证据不是干净机器WebView2安装或完整用户模拟盘验收；制品仍是C05源码，未包含后续预算和进程锁改动。

2026-09-22 增量：许可证伴随文件验证/复制与新回执自检为36项通过，覆盖上述两种PowerShell。该增量的独立安装器复审被工具内容过滤中止，未完成；不能使用前段历史接受替代此次复审。Workspace 制品 `20260922T145024123Z-6f9757ed` 已实际构建、核对来源并安装到全新隔离目录；安装后实际 EXE 的子进程导入、受限本地 HTTP、资源哈希与 profile 锁通过。该证据不包含当前原生窗口交互；精确快照和日志见 [当前增量验证](../docs/verification/PAPER_OPTIONAL_PRICE_20260922.md)。
