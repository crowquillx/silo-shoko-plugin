package reconcile

// StageHook, when set, is told as each stage of an update ends. Measurement
// only.
var StageHook func(stage string)

func stageDone(stage string) {
	if StageHook != nil {
		StageHook(stage)
	}
}
