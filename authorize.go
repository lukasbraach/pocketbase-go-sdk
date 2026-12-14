package pocketbase

import (
	"fmt"
	"sync"
	"time"

	"github.com/go-resty/resty/v2"
	"golang.org/x/sync/singleflight"
)

type authStore interface {
	authorizer
	IsValid() bool
	Token() string
}

type authorizer interface {
	authorize() error
}

type authorizeNoOp struct{}

func (a authorizeNoOp) authorize() error {
	return nil
}

func (a authorizeNoOp) IsValid() bool {
	return false
}

func (a authorizeNoOp) Token() string {
	return ""
}

type authorizeEmailPassword struct {
	email       string
	password    string
	mu          sync.Mutex // guards token and tokenValid
	token       string
	tokenValid  time.Time
	client      *resty.Client
	url         string
	tokenSingle singleflight.Group
}

func newAuthorizeEmailPassword(c *resty.Client, url string, email string, password string) authStore {
	return &authorizeEmailPassword{
		client:      c,
		email:       email,
		password:    password,
		url:         url,
		tokenSingle: singleflight.Group{},
	}
}

// invalidate forgets the token, so the next authorize logs in again. The
// client assumes a token lasts an hour; PocketBase may reject it sooner, for
// one after its token secret or the superuser's password changed.
func (a *authorizeEmailPassword) invalidate() {
	a.mu.Lock()
	a.tokenValid = time.Time{}
	a.mu.Unlock()
}

func (a *authorizeEmailPassword) authorize() error {
	type authResponse struct {
		Token string `json:"token"`
	}

	_, err, _ := a.tokenSingle.Do("auth", func() (interface{}, error) {
		if a.IsValid() {
			return nil, nil
		}

		resp, err := a.client.R().
			SetHeader("Content-Type", "application/json").
			SetBody(map[string]interface{}{
				"identity": a.email,
				"password": a.password,
			}).
			SetResult(&authResponse{}).
			SetHeader("Authorization", "").
			Post(a.url)

		if err != nil {
			return nil, fmt.Errorf("[auth] can't send request to pocketbase %w", err)
		}

		if resp.IsError() {
			return nil, fmt.Errorf("[auth] pocketbase returned status: %d, msg: %s, err %w",
				resp.StatusCode(),
				resp.String(),
				ErrInvalidResponse,
			)
		}

		auth := *resp.Result().(*authResponse)
		a.client.SetHeader("Authorization", auth.Token)
		a.mu.Lock()
		a.token = auth.Token
		a.tokenValid = time.Now().Add(60 * time.Minute)
		a.mu.Unlock()

		return nil, nil
	})
	return err
}

func (a *authorizeEmailPassword) IsValid() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return time.Now().Before(a.tokenValid)
}

func (a *authorizeEmailPassword) Token() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.token
}
