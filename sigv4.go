package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
)

type sigV4Auth struct {
	credentials aws.CredentialsProvider
	signer      *v4.Signer
	region      string
	service     string
}

func newSigV4Auth(region, service string) (*sigV4Auth, error) {
	service = strings.TrimSpace(service)
	if service == "" {
		service = "lambda"
	}
	options := []func(*awsconfig.LoadOptions) error{}
	if strings.TrimSpace(region) != "" {
		options = append(options, awsconfig.WithRegion(strings.TrimSpace(region)))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(), options...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}
	region = strings.TrimSpace(awsCfg.Region)
	if region == "" {
		return nil, errors.New("AWS region is not configured; set --aws-region or AWS_REGION")
	}
	credentials := aws.NewCredentialsCache(awsCfg.Credentials)
	if _, err := credentials.Retrieve(context.Background()); err != nil {
		return nil, fmt.Errorf("load AWS credentials: %w", err)
	}
	return &sigV4Auth{
		credentials: credentials,
		signer:      v4.NewSigner(),
		region:      region,
		service:     service,
	}, nil
}

func (a *sigV4Auth) sign(req *http.Request, payload []byte) error {
	credentials, err := a.credentials.Retrieve(req.Context())
	if err != nil {
		return err
	}
	hash := sha256.Sum256(payload)
	return a.signer.SignHTTP(req.Context(), credentials, req, hex.EncodeToString(hash[:]), a.service, a.region, time.Now().UTC())
}

func rejectSigV4ReservedHeaders(cfg Config) error {
	reserved := map[string]struct{}{
		"authorization":        {},
		"x-amz-date":           {},
		"x-amz-security-token": {},
		"x-amz-content-sha256": {},
	}
	check := func(headers http.Header, source string) error {
		for name := range headers {
			if _, ok := reserved[strings.ToLower(name)]; ok {
				return fmt.Errorf("%s header %q is managed by AWS SigV4; remove it when using --aws-sigv4", source, name)
			}
		}
		return nil
	}
	global, err := parseHeaders(cfg.Headers)
	if err != nil {
		return err
	}
	if err := check(global, "global"); err != nil {
		return err
	}
	for _, scenario := range cfg.Scenarios {
		headers := scenario.ParsedHeaders
		if headers == nil {
			headers = make(http.Header)
			for key, value := range scenario.Headers {
				headers.Set(key, value)
			}
		}
		if err := check(headers, fmt.Sprintf("scenario %q", scenario.Name)); err != nil {
			return err
		}
	}
	return nil
}
