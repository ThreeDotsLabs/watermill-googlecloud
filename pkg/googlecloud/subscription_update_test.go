package googlecloud

import (
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestSubscriptionUpdate(t *testing.T) {
	existing := func() *pubsubpb.Subscription {
		return &pubsubpb.Subscription{
			Name:                     "projects/p/subscriptions/s",
			Topic:                    "projects/p/topics/t",
			AckDeadlineSeconds:       10,
			MessageRetentionDuration: durationpb.New(7 * 24 * time.Hour),
			Labels:                   map[string]string{"env": "prod"},
			ExpirationPolicy:         &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(31 * 24 * time.Hour)},
		}
	}

	testCases := []struct {
		name        string
		desired     *pubsubpb.Subscription
		expected    []string
		expectError string
	}{
		{
			name:     "empty desired manages nothing",
			desired:  &pubsubpb.Subscription{},
			expected: nil,
		},
		{
			name: "matching desired is a no-op",
			desired: &pubsubpb.Subscription{
				AckDeadlineSeconds:       10,
				MessageRetentionDuration: durationpb.New(7 * 24 * time.Hour),
				Labels:                   map[string]string{"env": "prod"},
				ExpirationPolicy:         &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(31 * 24 * time.Hour)},
			},
			expected: nil,
		},
		{
			name: "ack deadline change",
			desired: &pubsubpb.Subscription{
				AckDeadlineSeconds: 60,
			},
			expected: []string{"ack_deadline_seconds"},
		},
		{
			name: "partial config does not touch other fields",
			desired: &pubsubpb.Subscription{
				RetainAckedMessages: true,
			},
			expected: []string{"retain_acked_messages"},
		},
		{
			name: "labels change",
			desired: &pubsubpb.Subscription{
				Labels: map[string]string{"env": "staging"},
			},
			expected: []string{"labels"},
		},
		{
			name: "empty expiration policy means never expire",
			desired: &pubsubpb.Subscription{
				ExpirationPolicy: &pubsubpb.ExpirationPolicy{},
			},
			expected: []string{"expiration_policy"},
		},
		{
			name: "dead letter and retry policies added",
			desired: &pubsubpb.Subscription{
				DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{
					DeadLetterTopic:     "projects/p/topics/dlq",
					MaxDeliveryAttempts: 5,
				},
				RetryPolicy: &pubsubpb.RetryPolicy{
					MinimumBackoff: durationpb.New(10 * time.Second),
					MaximumBackoff: durationpb.New(60 * time.Second),
				},
			},
			expected: []string{"dead_letter_policy", "retry_policy"},
		},
		{
			name: "exactly once turned on",
			desired: &pubsubpb.Subscription{
				EnableExactlyOnceDelivery: true,
			},
			expected: []string{"enable_exactly_once_delivery"},
		},
		{
			name: "filter mismatch is an error",
			desired: &pubsubpb.Subscription{
				Filter: `attributes.env = "prod"`,
			},
			expectError: "filter",
		},
		{
			name: "message ordering mismatch is an error",
			desired: &pubsubpb.Subscription{
				EnableMessageOrdering: true,
			},
			expectError: "enable_message_ordering",
		},
		{
			name: "push config on pull subscription is an error",
			desired: &pubsubpb.Subscription{
				PushConfig: &pubsubpb.PushConfig{PushEndpoint: "https://example.com/push"},
			},
			expectError: "push_config",
		},
		{
			name: "tags are not verified",
			desired: &pubsubpb.Subscription{
				Tags: map[string]string{"team": "backend"},
			},
			expected: nil,
		},
		{
			name: "empty policies manage nothing",
			desired: &pubsubpb.Subscription{
				DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{},
				RetryPolicy:      &pubsubpb.RetryPolicy{},
			},
			expected: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			update, mask, err := subscriptionUpdate(existing(), tc.desired)

			if tc.expectError != "" {
				require.ErrorContains(t, err, tc.expectError)
				assert.Empty(t, mask)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.expected, mask)
			assert.Equal(t, "projects/p/subscriptions/s", update.Name)
		})
	}
}

func TestSubscriptionUpdateCarriesDesiredValues(t *testing.T) {
	existing := &pubsubpb.Subscription{Name: "projects/p/subscriptions/s", AckDeadlineSeconds: 10}
	desired := &pubsubpb.Subscription{
		AckDeadlineSeconds: 60,
		Labels:             map[string]string{"env": "staging"},
	}

	update, mask, err := subscriptionUpdate(existing, desired)

	require.NoError(t, err)
	assert.Equal(t, []string{"ack_deadline_seconds", "labels"}, mask)
	assert.Equal(t, int32(60), update.AckDeadlineSeconds)
	assert.Equal(t, map[string]string{"env": "staging"}, update.Labels)
}

func TestSubscriptionUpdateLabelsMerge(t *testing.T) {
	existing := &pubsubpb.Subscription{
		Name:   "projects/p/subscriptions/s",
		Labels: map[string]string{"env": "prod", "owner": "ops"},
	}
	desired := &pubsubpb.Subscription{Labels: map[string]string{"env": "staging"}}

	update, mask, err := subscriptionUpdate(existing, desired)

	require.NoError(t, err)
	assert.Equal(t, []string{"labels"}, mask)
	assert.Equal(t, map[string]string{"env": "staging", "owner": "ops"}, update.Labels)
}

func TestSubscriptionUpdatePolicyDefaultsConverge(t *testing.T) {
	existing := &pubsubpb.Subscription{
		Name: "projects/p/subscriptions/s",
		DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{
			DeadLetterTopic:     "projects/p/topics/dlq",
			MaxDeliveryAttempts: 5,
		},
		RetryPolicy: &pubsubpb.RetryPolicy{
			MinimumBackoff: durationpb.New(10 * time.Second),
			MaximumBackoff: durationpb.New(600 * time.Second),
		},
	}
	desired := &pubsubpb.Subscription{
		DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{DeadLetterTopic: "projects/p/topics/dlq"},
		RetryPolicy:      &pubsubpb.RetryPolicy{MinimumBackoff: durationpb.New(10 * time.Second)},
	}

	_, mask, err := subscriptionUpdate(existing, desired)

	require.NoError(t, err)
	assert.Empty(t, mask)
}

func TestSubscriptionUpdatePartialConfigIgnoresUnmentionedFields(t *testing.T) {
	existing := &pubsubpb.Subscription{
		Name:                  "projects/p/subscriptions/s",
		Filter:                `attributes.env = "prod"`,
		EnableMessageOrdering: true,
		MessageTransforms:     []*pubsubpb.MessageTransform{{}},
		AckDeadlineSeconds:    10,
	}

	_, mask, err := subscriptionUpdate(existing, &pubsubpb.Subscription{AckDeadlineSeconds: 60})

	require.NoError(t, err)
	assert.Equal(t, []string{"ack_deadline_seconds"}, mask)
}

func TestSubscriptionUpdateEmptyDeliveryConfigsManageNothing(t *testing.T) {
	existing := &pubsubpb.Subscription{Name: "projects/p/subscriptions/s"}
	desired := &pubsubpb.Subscription{
		PushConfig:         &pubsubpb.PushConfig{},
		BigqueryConfig:     &pubsubpb.BigQueryConfig{},
		CloudStorageConfig: &pubsubpb.CloudStorageConfig{},
		BigtableConfig:     &pubsubpb.BigtableConfig{},
	}

	_, mask, err := subscriptionUpdate(existing, desired)

	require.NoError(t, err)
	assert.Empty(t, mask)
}

func TestSubscriptionUpdateZeroDurationsNormalize(t *testing.T) {
	existing := &pubsubpb.Subscription{
		Name:             "projects/p/subscriptions/s",
		ExpirationPolicy: &pubsubpb.ExpirationPolicy{},
		RetryPolicy: &pubsubpb.RetryPolicy{
			MinimumBackoff: durationpb.New(10 * time.Second),
			MaximumBackoff: durationpb.New(600 * time.Second),
		},
	}
	desired := &pubsubpb.Subscription{
		ExpirationPolicy: &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(0)},
		RetryPolicy: &pubsubpb.RetryPolicy{
			MinimumBackoff: durationpb.New(0),
			MaximumBackoff: durationpb.New(600 * time.Second),
		},
	}

	_, mask, err := subscriptionUpdate(existing, desired)

	require.NoError(t, err)
	assert.Empty(t, mask)
}

func TestSubscriptionUpdatePullSubscriptionPushConfig(t *testing.T) {
	existing := &pubsubpb.Subscription{
		Name: "projects/p/subscriptions/s",
		PushConfig: &pubsubpb.PushConfig{
			Attributes: map[string]string{"x-goog-version": "v1"},
		},
	}

	_, mask, err := subscriptionUpdate(existing, &pubsubpb.Subscription{})

	require.NoError(t, err)
	assert.Empty(t, mask)
}

func TestSubscriptionUpdatePartialPoliciesMerge(t *testing.T) {
	existing := &pubsubpb.Subscription{
		Name: "projects/p/subscriptions/s",
		DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{
			DeadLetterTopic: "projects/p/topics/dlq", MaxDeliveryAttempts: 10,
		},
		RetryPolicy: &pubsubpb.RetryPolicy{
			MinimumBackoff: durationpb.New(10 * time.Second),
			MaximumBackoff: durationpb.New(60 * time.Second),
		},
	}
	desired := &pubsubpb.Subscription{
		DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{DeadLetterTopic: "projects/p/topics/dlq2"},
		RetryPolicy:      &pubsubpb.RetryPolicy{MinimumBackoff: durationpb.New(20 * time.Second)},
	}

	update, mask, err := subscriptionUpdate(existing, desired)

	require.NoError(t, err)
	assert.Equal(t, []string{"dead_letter_policy", "retry_policy"}, mask)
	assert.Equal(t, int32(10), update.DeadLetterPolicy.MaxDeliveryAttempts)
	assert.Equal(t, 60*time.Second, update.RetryPolicy.MaximumBackoff.AsDuration())
}
