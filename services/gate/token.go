package gate

// token 签发/校验逻辑已迁移至 framework/token，供 game（签发）与 gate（校验）共用，
// 以避免 services/game/modules/user 与 services/gate 之间的循环依赖。
// 本文件保留空声明；新代码请直接使用 framework/token.Sign / Verify。
