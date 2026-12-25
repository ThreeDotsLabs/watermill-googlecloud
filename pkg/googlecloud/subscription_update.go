package googlecloud

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/ThreeDotsLabs/watermill"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// ErrSubscriptionConfigMismatch happens when an existing subscription
// differs from the desired configuration in a field that
// UpdateSubscriptionIfExists does not update.
var ErrSubscriptionConfigMismatch = errors.New("existing subscription configuration does not match desired configuration")

// reconcileSubscription applies the desired subscription config to an
// existing subscription when UpdateSubscriptionIfExists is set. It makes no
// update call when the existing subscription already matches.
// desired may be nil, in which case it is generated here. The create path
// passes the config it already generated so GenerateSubscription runs once.
func (s *Subscriber) reconcileSubscription(ctx context.Context, existing, desired *pubsubpb.Subscription, generated bool) error {
	if !s.config.UpdateSubscriptionIfExists {
		return nil
	}

	if !generated {
		if s.config.GenerateSubscription == nil {
			return nil
		}
		desired = s.config.GenerateSubscription(GenerateSubscriptionParams{})
	}
	if desired == nil {
		return nil
	}

	update, mask, err := subscriptionUpdate(existing, desired)
	if err != nil {
		return err
	}
	if len(mask) == 0 {
		return nil
	}

	s.logger.Info("Updating existing subscription to match desired configuration", watermill.LogFields{
		"subscription": existing.Name,
		"fields":       mask,
	})

	_, err = s.client.SubscriptionAdminClient.UpdateSubscription(ctx, &pubsubpb.UpdateSubscriptionRequest{
		Subscription: update,
		UpdateMask:   &fieldmaskpb.FieldMask{Paths: mask},
	})
	if err != nil {
		return errors.Wrapf(err, "could not update subscription %s", existing.Name)
	}

	return nil
}

// subscriptionUpdate diffs desired against existing and returns the update
// request body with its field mask. Only non-zero desired fields are
// managed, so partial config never clears fields it does not mention.
// Labels are merged over the existing ones. Differences in fields this
// adapter does not update return an error instead of being silently ignored.
func subscriptionUpdate(existing, desired *pubsubpb.Subscription) (*pubsubpb.Subscription, []string, error) {
	if err := checkUnsupportedFields(existing, desired); err != nil {
		return nil, nil, err
	}

	update := &pubsubpb.Subscription{Name: existing.Name}
	var mask []string

	if desired.AckDeadlineSeconds != 0 && desired.AckDeadlineSeconds != existing.AckDeadlineSeconds {
		update.AckDeadlineSeconds = desired.AckDeadlineSeconds
		mask = append(mask, "ack_deadline_seconds")
	}
	if desired.RetainAckedMessages && !existing.RetainAckedMessages {
		update.RetainAckedMessages = true
		mask = append(mask, "retain_acked_messages")
	}
	if desired.MessageRetentionDuration.AsDuration() != 0 &&
		desired.MessageRetentionDuration.AsDuration() != existing.MessageRetentionDuration.AsDuration() {
		update.MessageRetentionDuration = desired.MessageRetentionDuration
		mask = append(mask, "message_retention_duration")
	}
	if len(desired.Labels) > 0 {
		merged := maps.Clone(existing.Labels)
		if merged == nil {
			merged = map[string]string{}
		}
		maps.Copy(merged, desired.Labels)
		if !maps.Equal(merged, existing.Labels) {
			update.Labels = merged
			mask = append(mask, "labels")
		}
	}
	if policy := normalizedExpirationPolicy(desired.ExpirationPolicy); policy != nil &&
		!proto.Equal(policy, normalizedExpirationPolicy(existing.ExpirationPolicy)) {
		update.ExpirationPolicy = policy
		mask = append(mask, "expiration_policy")
	}
	if policy := normalizedDeadLetterPolicy(desired.DeadLetterPolicy, existing.DeadLetterPolicy); policy != nil &&
		!proto.Equal(policy, existing.DeadLetterPolicy) {
		update.DeadLetterPolicy = policy
		mask = append(mask, "dead_letter_policy")
	}
	if policy := normalizedRetryPolicy(desired.RetryPolicy, existing.RetryPolicy); policy != nil &&
		!proto.Equal(policy, existing.RetryPolicy) {
		update.RetryPolicy = policy
		mask = append(mask, "retry_policy")
	}
	if desired.EnableExactlyOnceDelivery && !existing.EnableExactlyOnceDelivery {
		update.EnableExactlyOnceDelivery = true
		mask = append(mask, "enable_exactly_once_delivery")
	}

	slices.Sort(mask)

	return update, mask, nil
}

// The server fills in defaults for omitted subfields, so desired policies
// are normalized the same way before diffing. An empty policy manages
// nothing.
// An expiration policy with no TTL means never expire, which the server
// returns as an empty policy. A nil policy manages nothing.
func normalizedExpirationPolicy(policy *pubsubpb.ExpirationPolicy) *pubsubpb.ExpirationPolicy {
	if policy == nil {
		return nil
	}
	if policy.Ttl.AsDuration() == 0 {
		return &pubsubpb.ExpirationPolicy{}
	}
	return policy
}

func normalizedDeadLetterPolicy(policy, existing *pubsubpb.DeadLetterPolicy) *pubsubpb.DeadLetterPolicy {
	if policy == nil || (policy.DeadLetterTopic == "" && policy.MaxDeliveryAttempts == 0) {
		return nil
	}

	merged := &pubsubpb.DeadLetterPolicy{}
	if existing != nil {
		merged = proto.Clone(existing).(*pubsubpb.DeadLetterPolicy)
	}
	if policy.DeadLetterTopic != "" {
		merged.DeadLetterTopic = policy.DeadLetterTopic
	}
	if policy.MaxDeliveryAttempts != 0 {
		merged.MaxDeliveryAttempts = policy.MaxDeliveryAttempts
	}
	if merged.MaxDeliveryAttempts == 0 {
		merged.MaxDeliveryAttempts = 5
	}

	return merged
}

func normalizedRetryPolicy(policy, existing *pubsubpb.RetryPolicy) *pubsubpb.RetryPolicy {
	if policy == nil || (policy.MinimumBackoff.AsDuration() == 0 && policy.MaximumBackoff.AsDuration() == 0) {
		return nil
	}

	merged := &pubsubpb.RetryPolicy{}
	if existing != nil {
		merged = proto.Clone(existing).(*pubsubpb.RetryPolicy)
	}
	if policy.MinimumBackoff.AsDuration() != 0 {
		merged.MinimumBackoff = policy.MinimumBackoff
	}
	if policy.MaximumBackoff.AsDuration() != 0 {
		merged.MaximumBackoff = policy.MaximumBackoff
	}
	if merged.MinimumBackoff.AsDuration() == 0 {
		merged.MinimumBackoff = durationpb.New(10 * time.Second)
	}
	if merged.MaximumBackoff.AsDuration() == 0 {
		merged.MaximumBackoff = durationpb.New(600 * time.Second)
	}

	return merged
}

// checkUnsupportedFields reports differences in fields that cannot change
// after creation (filter, message ordering) or that this pull adapter does
// not manage (delivery type, message transforms). Tags are input-only and
// never returned by the server, so they cannot be verified and are ignored.
func checkUnsupportedFields(existing, desired *pubsubpb.Subscription) error {
	mismatch := func(field string) error {
		return fmt.Errorf("%w: subscription %s differs in %s, which is not updated by this adapter; "+
			"change it outside the adapter or delete and recreate the subscription",
			ErrSubscriptionConfigMismatch, existing.Name, field)
	}

	switch {
	case existing.Detached || desired.Detached:
		return mismatch("detached")
	// The server returns a push_config with an empty endpoint for pull
	// subscriptions, so only a real endpoint counts.
	case existing.PushConfig.GetPushEndpoint() != "" || (desired.PushConfig != nil && !proto.Equal(desired.PushConfig, &pubsubpb.PushConfig{})):
		return mismatch("push_config")
	case existing.BigqueryConfig != nil || (desired.BigqueryConfig != nil && !proto.Equal(desired.BigqueryConfig, &pubsubpb.BigQueryConfig{})):
		return mismatch("bigquery_config")
	case existing.CloudStorageConfig != nil || (desired.CloudStorageConfig != nil && !proto.Equal(desired.CloudStorageConfig, &pubsubpb.CloudStorageConfig{})):
		return mismatch("cloud_storage_config")
	case existing.BigtableConfig != nil || (desired.BigtableConfig != nil && !proto.Equal(desired.BigtableConfig, &pubsubpb.BigtableConfig{})):
		return mismatch("bigtable_config")
	// Only fields the desired config explicitly sets are checked, so
	// partial config never fails on fields it does not mention.
	case desired.Filter != "" && desired.Filter != existing.Filter:
		return mismatch("filter")
	case desired.EnableMessageOrdering && !existing.EnableMessageOrdering:
		return mismatch("enable_message_ordering")
	case len(desired.MessageTransforms) > 0 && !slices.EqualFunc(desired.MessageTransforms, existing.MessageTransforms,
		func(a, b *pubsubpb.MessageTransform) bool { return proto.Equal(a, b) }):
		return mismatch("message_transforms")
	}

	return nil
}
