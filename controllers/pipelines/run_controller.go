package pipelines

import (
	"context"
	"fmt"
	"time"

	"github.com/sky-uk/kfp-operator/apis"
	"github.com/sky-uk/kfp-operator/controllers/pipelines/internal/logkeys"
	"github.com/sky-uk/kfp-operator/controllers/pipelines/internal/workflowfactory"
	"github.com/sky-uk/kfp-operator/internal/config"
	"github.com/sky-uk/kfp-operator/pkg/common"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	pipelineshub "github.com/sky-uk/kfp-operator/apis/pipelines/hub"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// RunReconciler reconciles a Run object
type RunReconciler struct {
	EC K8sExecutionContext
	StateHandler[*pipelineshub.Run]
	DependingOnPipelineReconciler[*pipelineshub.Run]
	DependingOnRunConfigurationReconciler[*pipelineshub.Run]
	ResourceReconciler[*pipelineshub.Run]
	ServiceManager ServiceResourceManager
}

func NewRunReconciler(
	ec K8sExecutionContext,
	workflowRepository WorkflowRepository,
	config config.ConfigSpec,
) *RunReconciler {
	return &RunReconciler{
		StateHandler: StateHandler[*pipelineshub.Run]{
			WorkflowRepository: workflowRepository,
			WorkflowFactory:    workflowfactory.RunWorkflowFactory(config),
		},
		EC: ec,
		DependingOnPipelineReconciler: DependingOnPipelineReconciler[*pipelineshub.Run]{
			EC: ec,
		},
		DependingOnRunConfigurationReconciler: DependingOnRunConfigurationReconciler[*pipelineshub.Run]{
			EC: ec,
		},
		ResourceReconciler: ResourceReconciler[*pipelineshub.Run]{
			EC:     ec,
			Config: config,
		},
		ServiceManager: ServiceManager{
			client: &ec.Client,
			scheme: ec.Scheme,
			config: &config,
		},
	}
}

//+kubebuilder:rbac:groups=pipelines.kubeflow.org,resources=runs,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=pipelines.kubeflow.org,resources=runs/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=pipelines.kubeflow.org,resources=runs/finalizers,verbs=update
//+kubebuilder:rbac:groups="",resources=events,verbs=create;patch
//+kubebuilder:rbac:groups=pipelines.kubeflow.org,resources=pipelines,verbs=get;list;watch

func (r *RunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	startTime := time.Now()
	logger.V(2).Info("reconciliation started")

	var run = &pipelineshub.Run{}
	if err := r.EC.Client.NonCached.Get(ctx, req.NamespacedName, run); err != nil {
		logger.Error(err, "unable to fetch run")
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	logger.V(3).Info("found run", "resource", run)

	result, err := r.handleCompletion(ctx, run)
	if err != nil {
		return result, err
	}

	retryResult, shouldReturn, err := r.handleRetry(ctx, run)
	if err != nil {
		return retryResult, err
	}
	if shouldReturn {
		return retryResult, nil
	}

	provider, err := r.LoadProvider(ctx, run.Spec.Provider)
	if err != nil {
		return ctrl.Result{}, err
	}

	_, unresolvedOptParams, err := run.Spec.ResolveParameters(run.Status.Dependencies)

	if err != nil {
		message := fmt.Sprintf("Unable to resolve parameters: %v", err)
		updateStatus := From(run.Status.Status).WithSyncStateCondition(apis.Succeeded, metav1.Now(), message)
		if err := updateStatus.execute(ctx, r.EC, run); err != nil {
			return ctrl.Result{}, err
		}
	}

	if run.Status.Dependencies.Pipeline.Version == "" {
		if changed, err := r.handleDependentRuns(ctx, run); changed || err != nil {
			return ctrl.Result{}, err
		}

		if changed, err := r.handleObservedPipelineVersion(ctx, run.Spec.Pipeline, run); changed || err != nil {
			return ctrl.Result{}, err
		}

		return ctrl.Result{}, nil
	}

	RecordUnresolvedOptParams(run, r.EC.Recorder, unresolvedOptParams)

	providerSvc, err := r.ServiceManager.Get(ctx, &provider)
	if err != nil {
		return ctrl.Result{}, err
	}

	commands := r.StateHandler.StateTransition(ctx, provider, *providerSvc, run)

	for i := range commands {
		if err := commands[i].execute(ctx, r.EC, run); err != nil {
			logger.Error(err, "error executing command", logkeys.Command, commands[i])
			return result, err
		}
	}

	duration := time.Since(startTime)
	logger.V(2).Info("reconciliation ended", logkeys.Duration, duration)

	return result, nil
}

func (r *RunReconciler) handleCompletion(ctx context.Context, run *pipelineshub.Run) (ctrl.Result, error) {
	if err := r.markCompletedIfCompleted(ctx, run); err != nil {
		return ctrl.Result{}, err
	}

	if r.Config.RunCompletionTTL == nil || run.Status.MarkedCompletedAt == nil || run.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}

	ttlExpiry := run.Status.MarkedCompletedAt.Time.Add(r.Config.RunCompletionTTL.Duration)

	if time.Now().After(ttlExpiry) {
		err := r.EC.Client.Delete(ctx, run)
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: time.Until(ttlExpiry)}, nil
}

func (r *RunReconciler) handleRetry(ctx context.Context, run *pipelineshub.Run) (ctrl.Result, bool, error) {
	logger := log.FromContext(ctx)

	currentState := run.Status.Conditions.GetSyncStateFromReason()
	if currentState != apis.Failed && currentState != apis.Retrying {
		return ctrl.Result{}, false, nil
	}

	retryPolicy := run.Spec.RetryPolicy
	if retryPolicy == nil || retryPolicy.MaxRetries <= 0 {
		return ctrl.Result{}, false, nil
	}

	retryStatus := run.Status.RetryStatus
	if retryStatus == nil {
		retryStatus = &pipelineshub.RetryStatus{}
	}

	if !retryPolicy.ShouldRetry(retryStatus.RetryCount) {
		logger.V(2).Info("max retries reached, not retrying", "retryCount", retryStatus.RetryCount, "maxRetries", retryPolicy.MaxRetries)
		return ctrl.Result{}, false, nil
	}

	now := time.Now()

	if currentState == apis.Failed {
		failureMessage := run.Status.Conditions.SynchronizationSucceeded().Message
		backoff := retryPolicy.CalculateBackoff(retryStatus.RetryCount)
		nextRetryTime := metav1.NewTime(now.Add(backoff))

		retryStatus.LastFailureMessage = failureMessage
		retryStatus.NextRetryTime = &nextRetryTime
		run.Status.RetryStatus = retryStatus

		run.Status.Conditions = run.Status.Conditions.SetReasonForSyncState(apis.Retrying)

		if err := r.EC.Client.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, false, err
		}

		logger.Info("run failed, scheduling retry", "retryCount", retryStatus.RetryCount, "nextRetryTime", nextRetryTime, "backoff", backoff)
		r.EC.Recorder.Eventf(run, EventTypes.Normal, "Retrying", "Scheduling retry %d/%d in %s", retryStatus.RetryCount+1, retryPolicy.MaxRetries, backoff)

		return ctrl.Result{RequeueAfter: backoff}, true, nil
	}

	if currentState == apis.Retrying {
		if retryStatus.NextRetryTime != nil && now.Before(retryStatus.NextRetryTime.Time) {
			requeueAfter := time.Until(retryStatus.NextRetryTime.Time)
			logger.V(2).Info("waiting for retry time", "nextRetryTime", retryStatus.NextRetryTime, "requeueAfter", requeueAfter)
			return ctrl.Result{RequeueAfter: requeueAfter}, true, nil
		}

		retryStatus.RetryCount++
		nowTime := metav1.NewTime(now)
		retryStatus.LastRetryTime = &nowTime
		retryStatus.NextRetryTime = nil
		run.Status.RetryStatus = retryStatus

		run.Status.Conditions = run.Status.Conditions.SetReasonForSyncState(apis.Creating)

		if err := r.EC.Client.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, false, err
		}

		logger.Info("executing retry", "retryCount", retryStatus.RetryCount)
		r.EC.Recorder.Eventf(run, EventTypes.Normal, "Retrying", "Executing retry %d/%d", retryStatus.RetryCount, retryPolicy.MaxRetries)

		return ctrl.Result{Requeue: true}, true, nil
	}

	return ctrl.Result{}, false, nil
}

func (r *RunReconciler) markCompletedIfCompleted(ctx context.Context, run *pipelineshub.Run) error {
	if run.Status.CompletionState != "" && run.Status.MarkedCompletedAt == nil {
		now := metav1.Now()
		run.Status.MarkedCompletedAt = &now
		return r.EC.Client.Status().Update(ctx, run)
	}

	return nil
}

func (r *RunReconciler) reconciliationRequestsForPipeline(
	ctx context.Context,
	pipeline client.Object,
) []reconcile.Request {
	referencingRuns := &pipelineshub.RunList{}
	listOps := &client.ListOptions{
		FieldSelector: fields.OneTermEqualSelector(pipelineRefField, pipeline.GetName()),
		Namespace:     pipeline.GetNamespace(),
	}

	err := r.EC.Client.Cached.List(ctx, referencingRuns, listOps)
	if err != nil {
		return []reconcile.Request{}
	}

	requests := make([]reconcile.Request, len(referencingRuns.Items))
	for i, item := range referencingRuns.Items {
		requests[i] = reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      item.GetName(),
				Namespace: item.GetNamespace(),
			},
		}
	}
	return requests
}

func (r *RunReconciler) reconciliationRequestsForRunconfigurations(
	ctx context.Context,
	runConfiguration client.Object,
) []reconcile.Request {
	referencingRuns := &pipelineshub.RunList{}
	rcNamespacedName, err := common.NamespacedName{
		Name:      runConfiguration.GetName(),
		Namespace: runConfiguration.GetNamespace(),
	}.String()
	if err != nil {
		return []reconcile.Request{}
	}

	listOps := &client.ListOptions{
		FieldSelector: fields.OneTermEqualSelector(rcRefField, rcNamespacedName),
	}

	err = r.EC.Client.Cached.List(ctx, referencingRuns, listOps)
	if err != nil {
		return []reconcile.Request{}
	}

	requests := make([]reconcile.Request, len(referencingRuns.Items))
	for i, item := range referencingRuns.Items {
		requests[i] = reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      item.GetName(),
				Namespace: item.GetNamespace(),
			},
		}
	}
	return requests
}

func (r *RunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	run := &pipelineshub.Run{}
	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		For(run)

	controllerBuilder = r.ResourceReconciler.setupWithManager(controllerBuilder, run)
	controllerBuilder, err := r.DependingOnPipelineReconciler.setupWithManager(
		mgr,
		controllerBuilder,
		run,
		r.reconciliationRequestsForPipeline,
	)
	if err != nil {
		return err
	}
	controllerBuilder, err = r.DependingOnRunConfigurationReconciler.setupWithManager(
		mgr,
		controllerBuilder,
		run,
		r.reconciliationRequestsForRunconfigurations,
	)
	if err != nil {
		return err
	}

	return controllerBuilder.Complete(r)
}

func RecordUnresolvedOptParams(
	resource client.Object,
	recorder record.EventRecorder,
	params []pipelineshub.Parameter,
) {
	for _, p := range params {
		recorder.Eventf(
			resource,
			EventTypes.Normal,
			EventReasons.Synced,
			"Unable to resolve parameter '%s', but skipping as it is marked as optional.",
			p.Name,
		)
	}
}
