package awsdeploy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// imageRegistry is the registry imageRepository is published to.
const imageRegistry = "https://ghcr.io"

// imagePath is imageRepository without its registry host.
const imagePath = "block/schemabot"

// imageLookupTimeout bounds the two registry requests NewestMainImage makes.
const imageLookupTimeout = 30 * time.Second

// manifestTypes are the manifest kinds a registry may answer a tag with: a
// multi-platform index, or a single image's manifest.
var manifestTypes = strings.Join([]string{
	"application/vnd.oci.image.index.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json",
	"application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.v2+json",
}, ", ")

var imageDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// NewestMainImage returns the newest build of main pinned by its digest, as
// ghcr.io/block/schemabot@sha256:…. The latest tag moves with every merge,
// so naming it would leave a running service on whichever build it first
// pulled: Terraform sees the same image string and changes nothing. Pinning
// the digest makes a later create roll the service to the build that is
// newest then.
func NewestMainImage(ctx context.Context, client *http.Client) (string, error) {
	digest, err := tagDigest(ctx, client, imageRegistry, "latest")
	if err != nil {
		return "", err
	}
	return imageRepository + "@" + digest, nil
}

// tagDigest asks registry for the digest of SchemaBot's image at tag, with
// the anonymous pull token a public repository hands out.
func tagDigest(ctx context.Context, client *http.Client, registry, tag string) (string, error) {
	const repository = imagePath
	ctx, cancel := context.WithTimeout(ctx, imageLookupTimeout)
	defer cancel()
	token, err := pullToken(ctx, client, registry, repository)
	if err != nil {
		return "", err
	}
	url := fmt.Sprintf("%s/v2/%s/manifests/%s", registry, repository, tag)
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return "", fmt.Errorf("look up the %s:%s image: %w", repository, tag, err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", manifestTypes)
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("look up the %s:%s image: %w", repository, tag, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("look up the %s:%s image: the registry answered %s", repository, tag, resp.Status)
	}
	digest := resp.Header.Get("Docker-Content-Digest")
	if !imageDigest.MatchString(digest) {
		return "", fmt.Errorf("look up the %s:%s image: the registry answered without a sha256 digest", repository, tag)
	}
	return digest, nil
}

// pullToken gets an anonymous token to pull repository from registry.
func pullToken(ctx context.Context, client *http.Client, registry, repository string) (string, error) {
	url := fmt.Sprintf("%s/token?scope=repository:%s:pull", registry, repository)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", fmt.Errorf("get a token to pull %s: %w", repository, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("get a token to pull %s: %w", repository, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("get a token to pull %s: the registry answered %s", repository, resp.Status)
	}
	var body struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
		return "", fmt.Errorf("read the token to pull %s: %w", repository, err)
	}
	if body.Token == "" {
		return "", fmt.Errorf("get a token to pull %s: the registry answered without one", repository)
	}
	return body.Token, nil
}
