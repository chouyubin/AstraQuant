AstraQuant Stage 1 独立体验账户

运行同目录的“Stage1-独立体验账户.cmd”。启动器只验证 Windows LOCALAPPDATA 和同目录的 AstraQuant-Next-Simulation-x64.exe，再为当前 Windows 用户设置独立数据根：

%LOCALAPPDATA%\AstraQuant-Next-Stage1-Experience\stage1-cash-paper-20260926-01

这是 AQ_NEXT_DATA_DIR 数据根，不是 profile 子目录。首次打开后仍需在产品界面自行完成配置。启动器不会导入账户、账本、授权或凭据；不会修改注册表或系统环境变量。无法验证前置路径时会退出，不会回退到默认数据目录。

工程 QA 使用 build\qa-stage1-native-20260926T112454302Z-e05fd8fe，与上述体验数据根完全分开。QA 由独立验收者使用 localhost 受控模型fixture和此版本EXE验证；体验根在交付时保持未创建、未配置。
