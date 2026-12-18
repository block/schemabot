package awsdeploy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
)

// EnsureStateBucket creates the state bucket when it does not exist, and
// makes sure it is private and versioned, so an earlier state can be
// recovered, whether it created it or found it. The state holds database
// passwords and API tokens, so a bucket found from an earlier run, or one that
// a run stopped part-way through setting up, gets the same protections as a
// new one. S3 encrypts every bucket by default. It reports whether it created
// the bucket.
func EnsureStateBucket(ctx context.Context, client *s3.Client, bucket, region string) (bool, error) {
	created := false
	_, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	var notFound *s3types.NotFound
	switch {
	case err == nil:
	case errors.As(err, &notFound):
		input := &s3.CreateBucketInput{Bucket: aws.String(bucket)}
		// us-east-1 is the default location and refuses an explicit constraint.
		if region != "us-east-1" {
			input.CreateBucketConfiguration = &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(region)}
		}
		if _, err := client.CreateBucket(ctx, input); err != nil {
			return false, fmt.Errorf("create state bucket %s in %s: %w", bucket, region, err)
		}
		created = true
	default:
		return false, fmt.Errorf("check state bucket %s: %w", bucket, err)
	}
	if _, err := client.PutPublicAccessBlock(ctx, &s3.PutPublicAccessBlockInput{
		Bucket: aws.String(bucket),
		PublicAccessBlockConfiguration: &s3types.PublicAccessBlockConfiguration{
			BlockPublicAcls: aws.Bool(true), BlockPublicPolicy: aws.Bool(true),
			IgnorePublicAcls: aws.Bool(true), RestrictPublicBuckets: aws.Bool(true),
		},
	}); err != nil {
		return created, fmt.Errorf("block public access to state bucket %s: %w", bucket, err)
	}
	if _, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(bucket),
		VersioningConfiguration: &s3types.VersioningConfiguration{Status: s3types.BucketVersioningStatusEnabled},
	}); err != nil {
		return created, fmt.Errorf("turn on versioning for state bucket %s: %w", bucket, err)
	}
	return created, nil
}

// seedMarkerKey records that the shop sample was created, so a later create
// never puts back a table the user dropped.
func seedMarkerKey(name string) string { return name + "/seeded" }

// Seeded reports whether the shop sample was already created for name.
func Seeded(ctx context.Context, client *s3.Client, bucket, name string) (bool, error) {
	_, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(seedMarkerKey(name))})
	if err == nil {
		return true, nil
	}
	var notFound *s3types.NotFound
	if errors.As(err, &notFound) {
		return false, nil
	}
	return false, fmt.Errorf("check s3://%s/%s: %w", bucket, seedMarkerKey(name), err)
}

// MarkSeeded records that the shop sample exists for name.
func MarkSeeded(ctx context.Context, client *s3.Client, bucket, name string) error {
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(seedMarkerKey(name)), Body: bytes.NewReader(nil),
	}); err != nil {
		return fmt.Errorf("write s3://%s/%s: %w", bucket, seedMarkerKey(name), err)
	}
	return nil
}

// ClearSeeded forgets the shop sample for name, once its server is deleted.
func ClearSeeded(ctx context.Context, client *s3.Client, bucket, name string) error {
	if _, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(seedMarkerKey(name))}); err != nil {
		return fmt.Errorf("delete s3://%s/%s: %w", bucket, seedMarkerKey(name), err)
	}
	return nil
}

// seedTimeout bounds the seed task: pulling a database client image and
// running a few statements takes a minute or two.
const seedTimeout = 10 * time.Minute

// RunSeed runs the task that creates the shop sample and waits for it to
// finish. A task that exits non-zero is an error naming the log group.
func RunSeed(ctx context.Context, client *ecs.Client, outputs Outputs) error {
	run, err := client.RunTask(ctx, &ecs.RunTaskInput{
		Cluster:        aws.String(outputs.Seed.Cluster),
		TaskDefinition: aws.String(outputs.Seed.TaskDefinition),
		LaunchType:     ecstypes.LaunchTypeFargate,
		NetworkConfiguration: &ecstypes.NetworkConfiguration{AwsvpcConfiguration: &ecstypes.AwsVpcConfiguration{
			Subnets:        outputs.Seed.SubnetIDs,
			SecurityGroups: []string{outputs.Seed.SecurityGroup},
			// The task pulls a public database client image.
			AssignPublicIp: ecstypes.AssignPublicIpEnabled,
		}},
	})
	if err != nil {
		return fmt.Errorf("start the shop sample task on cluster %s: %w", outputs.Seed.Cluster, err)
	}
	if len(run.Failures) > 0 || len(run.Tasks) != 1 {
		return fmt.Errorf("start the shop sample task on cluster %s: %s", outputs.Seed.Cluster, describeFailures(run.Failures))
	}
	taskARN := aws.ToString(run.Tasks[0].TaskArn)
	waiter := ecs.NewTasksStoppedWaiter(client)
	described, err := waiter.WaitForOutput(ctx, &ecs.DescribeTasksInput{Cluster: aws.String(outputs.Seed.Cluster), Tasks: []string{taskARN}}, seedTimeout)
	if err != nil {
		return fmt.Errorf("wait for the shop sample task %s: %w", taskARN, err)
	}
	task := described.Tasks[0]
	for _, container := range task.Containers {
		if container.ExitCode == nil || *container.ExitCode != 0 {
			return fmt.Errorf("the shop sample task %s failed (%s); its output is in log group %s under seed/", taskARN, aws.ToString(task.StoppedReason), outputs.LogGroup)
		}
	}
	return nil
}

func describeFailures(failures []ecstypes.Failure) string {
	if len(failures) == 0 {
		return "ECS started no task"
	}
	return aws.ToString(failures[0].Reason) + " " + aws.ToString(failures[0].Detail)
}

// APIToken reads the token named name from the api-tokens secret.
func APIToken(ctx context.Context, client *secretsmanager.Client, secretARN, name string) (string, error) {
	out, err := client.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String(secretARN)})
	if err != nil {
		return "", fmt.Errorf("read API tokens from %s: %w", secretARN, err)
	}
	var tokens map[string]string
	if err := json.Unmarshal([]byte(aws.ToString(out.SecretString)), &tokens); err != nil {
		return "", fmt.Errorf("read API tokens from %s: %w", secretARN, err)
	}
	token, ok := tokens[name]
	if !ok {
		return "", fmt.Errorf("%s holds no %q token", secretARN, name)
	}
	return token, nil
}

// WaitHealthy polls url's health endpoint until it answers 200 or ctx ends.
// The load balancer can take a minute after the service is steady.
func WaitHealthy(ctx context.Context, httpClient *http.Client, url string) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var last string
	for {
		status, err := healthStatus(ctx, httpClient, url)
		switch {
		case err != nil:
			last = err.Error()
		case status == http.StatusOK:
			return nil
		default:
			last = http.StatusText(status)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s/health did not answer 200 (last: %s): %w", url, last, ctx.Err())
		case <-ticker.C:
		}
	}
}

func healthStatus(ctx context.Context, httpClient *http.Client, url string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/health", nil)
	if err != nil {
		return 0, fmt.Errorf("build the health request for %s: %w", url, err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("GET %s/health: %w", url, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}
