package service

func StopSchedulingDiagnosticsCollector() {
	if collector := schedulingDiagnosticsCollectorInstance.Load(); collector != nil {
		collector.Stop()
	}
}
