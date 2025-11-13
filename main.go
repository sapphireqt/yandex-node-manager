package main

import (
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/kubectl/pkg/drain"
)

const preemptibleLabelSelector = "yandex.cloud/preemptible=true"
const nodeTTL 								 = 20 * time.Hour
const nodeOperationTimeout     = 10 * time.Minute
const waitForNode 					   = false

// filterNodesRunningMoreThan20h returns nodes whose creation timestamp is older than 20 hours.
func filterNodesRunningTooLong(nodes []corev1.Node, ttl time.Duration) []corev1.Node {
	cutoff := time.Now().Add(-ttl)
	result := make([]corev1.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.CreationTimestamp.Time.Before(cutoff) {
			result = append(result, n)
		}
	}
	return result
}

func isNodeReadyAndSchedulable(n *corev1.Node) bool {
	if n == nil || n.Spec.Unschedulable {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func countNodesByRole(ctx context.Context, client kubernetes.Interface, role string) (total int, ready int, names []string, err error) {
	list, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: "role=" + role,
	})
	if err != nil {
		return 0, 0, nil, err
	}
	total = len(list.Items)
	ready = 0
	names = make([]string, 0, total)
	for _, n := range list.Items {
		nCopy := n
		names = append(names, nCopy.Name)
		if isNodeReadyAndSchedulable(&nCopy) {
			ready++
		}
	}
	return total, ready, names, nil
}

func waitForReplacementNode(ctx context.Context, client kubernetes.Interface, role string, prevTotal, prevReady int, logger logrus.FieldLogger) bool {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logger.WithError(ctx.Err()).Warn("timeout while waiting for replacement node")
			return false
		case <-ticker.C:
			total, ready, names, err := countNodesByRole(ctx, client, role)
			if err != nil {
				logger.WithError(err).Warn("failed to count nodes by role")
				continue
			}
			logger.WithFields(logrus.Fields{
				"role":        role,
				"total":       total,
				"ready":       ready,
				"targetTotal": prevTotal,
				"targetReady": prevReady,
			}).Info("waiting for replacement node")
			if total >= prevTotal && ready >= prevReady {
				logger.WithFields(logrus.Fields{
					"role":  role,
					"total": total,
					"ready": ready,
					"nodes": strings.Join(names, ", "),
				}).Info("replacement node is up")
				return true
			}
		}
	}
}

// drainAndDeleteNodes: use kubectl/pkg/drain to cordon, drain, and delete nodes with a timeout.
func drainAndDeleteNodes(parentCtx context.Context, client kubernetes.Interface, baseLogger logrus.FieldLogger, nodes []corev1.Node) {
	if len(nodes) == 0 {
		return
	}

	role := nodes[0].Labels["role"]
	if role == "" {
		baseLogger.Warn("role label is empty for provided nodes; skipping replacement wait logic")
	}

	// Baseline counts for the role at start: total nodes and ready nodes
	prevTotal, prevReady := 0, 0
	if role != "" {
		if t, r, _, err := countNodesByRole(parentCtx, client, role); err == nil {
			prevTotal, prevReady = t, r
		} else {
			baseLogger.WithError(err).Warn("failed to get initial role counts; replacement wait may be skipped")
		}
	}

	for _, node := range nodes {
		nodeLogger := baseLogger.WithField("node", node.Name)
		ctx, cancel := context.WithTimeout(parentCtx, nodeOperationTimeout)

		helper := &drain.Helper{
			Ctx:                   ctx,
			Client:                client,
			Force:                 false,      // PDB matters!
			IgnoreAllDaemonSets:   true,
			DeleteEmptyDirData:    true,
			GracePeriodSeconds:    -1,
			Timeout:               nodeOperationTimeout,
			Out:                   io.Discard,
			ErrOut:                io.Discard,
			OnPodDeletedOrEvicted: func(pod *corev1.Pod, usingEviction bool) {},
		}

		// Fetch the latest node object
		latest, err := client.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
		if err != nil {
			nodeLogger.WithError(err).Error("failed to get node")
			cancel()
			continue
		}

		// Cordon
		if err := drain.RunCordonOrUncordon(helper, latest, true); err != nil {
			nodeLogger.WithError(err).Error("failed to cordon node")
			cancel()
			continue
		}
		nodeLogger.Infof("node cordoned: %s", latest.Name)

		// Drain
		if err := drain.RunNodeDrain(helper, latest.Name); err != nil {
			nodeLogger.WithError(err).Error("failed to drain node within timeout")
			cancel()
			continue
		}
		nodeLogger.Infof("node drained: %s", latest.Name)

		// Delete the node
		if err := client.CoreV1().Nodes().Delete(ctx, latest.Name, metav1.DeleteOptions{}); err != nil {
			nodeLogger.WithError(err).Error("failed to delete node")
		} else {
			nodeLogger.Infof("node deleted: %s", latest.Name)
		}

		// Wait until the autoscaler restores the group's size and there are at least as many Ready nodes as before deletion
		if role != "" && prevTotal > 0 && waitForNode {
			if ok := waitForReplacementNode(ctx, client, role, prevTotal, prevReady, nodeLogger); ok {
				// Refresh baseline counts for the next iteration
				if t, r, _, err := countNodesByRole(ctx, client, role); err == nil {
					prevTotal, prevReady = t, r
				}
			} else {
				nodeLogger.Warn("proceeding without confirmed replacement due to timeout")
			}
		}

		cancel()
	}
}

func main() {
	ctx := context.Background()

	logger := logrus.New()
	logger.SetOutput(os.Stdout)
	logger.SetFormatter(&logrus.JSONFormatter{
		TimestampFormat: time.RFC3339Nano,
		FieldMap: logrus.FieldMap{
			logrus.FieldKeyTime:  "timestamp",
			logrus.FieldKeyMsg:   "message",
			logrus.FieldKeyLevel: "level",
		},
	})
	logger.SetLevel(logrus.InfoLevel)

	cfg, err := rest.InClusterConfig()
	if err != nil {
		// Fallback to local kubeconfig with current active context
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		overrides := &clientcmd.ConfigOverrides{}
		kubeCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)

		cfgLocal, err2 := kubeCfg.ClientConfig()
		if err2 != nil {
			logger.WithError(err).WithField("fallback_error", err2).Error("failed to load kubernetes config (in-cluster and kubeconfig)")
			os.Exit(1)
		}

		if raw, err3 := kubeCfg.RawConfig(); err3 == nil {
			logger.WithFields(logrus.Fields{
				"source":         "kubeconfig",
				"currentContext": raw.CurrentContext,
			}).Info("using kubernetes config")
		} else {
			logger.WithField("source", "kubeconfig").Info("using kubernetes config")
		}
		cfg = cfgLocal
	} else {
		logger.WithField("source", "in-cluster").Info("using kubernetes config")
	}

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		logger.WithError(err).Error("failed to create kubernetes client")
		os.Exit(1)
	}

	nodes, err := clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		LabelSelector: preemptibleLabelSelector,
	})
	if err != nil {
		logger.WithError(err).WithField("labelSelector", preemptibleLabelSelector).Error("failed to list nodes")
		os.Exit(1)
	}

	oldNodes := filterNodesRunningTooLong(nodes.Items, nodeTTL)
	nodeGroups := make(map[string][]corev1.Node)
	for _, node := range oldNodes {
		role := node.Labels["role"]
		if role == "" {
			logger.WithField("node", node.Name).Error("node has no role label")
			continue
		}
		nodeGroups[role] = append(nodeGroups[role], node)
	}

	// Drain and delete nodes one by one with timeout
	var wg sync.WaitGroup
	for role, nodeGroup := range nodeGroups {
		wg.Add(1)
		go func(role string, group []corev1.Node) {
			defer wg.Done()
			drainAndDeleteNodes(ctx, clientset, logger.WithField("role", role), group)
		}(role, nodeGroup)
	}
	wg.Wait()
}
