package service

// Module 业务模块接口，挂载在 Service 下（spec §4.4）。
//
// 通过代码期注册（RegisterServiceType + AddModule），模块名仅用于可读名与日志，
// 不参与寻址。所有 handler 在宿主 Service 的 dispatch 协程执行。
type Module interface {
	// OnInit 初始化模块，宿主 Service 创建时被调用。
	OnInit(s *Service) error
	// OnDestroy 销毁模块，宿主 Service 停止时逆序调用。
	OnDestroy() error
}
