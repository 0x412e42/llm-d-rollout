package main

import (
	"os"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

func main() {
	config := parseFlags()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&config.log)))

	if err := run(config); err != nil {
		ctrl.Log.Error(err, "manager failed")
		os.Exit(1)
	}
}

func run(config config) error {
	if err := config.validate(); err != nil {
		return err
	}
	mgr, err := newManager(config)
	if err != nil {
		return err
	}
	reconciler, err := newReconciler(mgr, config.prometheusURL, config.profilesPath)
	if err != nil {
		return err
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}
