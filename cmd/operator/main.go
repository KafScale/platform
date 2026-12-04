// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// This project is supported and financed by Scalytics, Inc. (www.scalytics.io).
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"flag"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	kafscalev1 "github.com/KafScale/platform/v2/api/v1"
	"github.com/KafScale/platform/v2/pkg/operator"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(kafscalev1.AddToScheme(scheme))
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "proxy-tls-floor" {
		runProxyTLSFloor(os.Args[2:])
		return
	}
	var metricsAddr string
	var enableLeaderElection bool
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election for controller manager.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
		Client: operator.SecretClientOptions(),
		Cache:  operator.SecretCacheOptions(),
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},
		LeaderElection:   enableLeaderElection,
		LeaderElectionID: leaderElectionID(),
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	operator.RunProxyStartupChecks(context.Background(), mgr.GetAPIReader(), setupLog)

	publisher := operator.NewSnapshotPublisher(mgr.GetClient())

	if err := operator.NewClusterReconciler(mgr, publisher).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "KafscaleCluster")
		os.Exit(1)
	}

	if err := operator.NewTopicReconciler(mgr, publisher).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "KafscaleTopic")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}

func runProxyTLSFloor(args []string) {
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	opts, err := operator.ParseFloorJobArgs(args)
	if err != nil {
		setupLog.Error(err, "invalid proxy-tls-floor arguments")
		os.Exit(2)
	}
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "unable to create a client")
		os.Exit(1)
	}
	if err := operator.RunProxyTLSFloorJob(ctrl.SetupSignalHandler(), c, opts); err != nil {
		setupLog.Error(err, "proxy-tls-floor failed")
		os.Exit(1)
	}
	setupLog.Info("proxy-tls-floor applied")
}

func leaderElectionID() string {
	if val := strings.TrimSpace(os.Getenv("KAFSCALE_OPERATOR_LEADER_KEY")); val != "" {
		return val
	}
	return "kafscale-operator"
}
