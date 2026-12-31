package main

import (
	"crypto/tls"
	"crypto/x509"
	"os"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// The user a run signs in as over TLS, from the environment. Without one the
// gateway's network is trusted.
type signIn struct {
	user, password string
	tls            *tls.Config
}

func fromEnvironment() *signIn {
	user, ok := os.LookupEnv("OZZY_TEST_KAFKA_USER")
	if !ok {
		return nil
	}
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(os.Getenv("OZZY_TEST_KAFKA_CA"))
	if err != nil || !roots.AppendCertsFromPEM(pem) {
		panic("OZZY_TEST_KAFKA_CA names no certificate file")
	}
	return &signIn{user, os.Getenv("OZZY_TEST_KAFKA_PASSWORD"), &tls.Config{RootCAs: roots}}
}

// What a franz-go client is given besides `options`: it signs in with
// SCRAM-SHA-512.
func connecting(bootstrap string, options []kgo.Opt) []kgo.Opt {
	options = append(options, kgo.SeedBrokers(bootstrap))
	if as := fromEnvironment(); as != nil {
		auth := scram.Auth{User: as.user, Pass: as.password}
		options = append(options, kgo.DialTLSConfig(as.tls), kgo.SASL(auth.AsSha512Mechanism()))
	}
	return options
}

// A franz-go client.
func newClient(bootstrap string, options ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(connecting(bootstrap, options)...)
}

// A franz-go group member that commits its offsets in transactions.
func newSession(bootstrap string, options ...kgo.Opt) (*kgo.GroupTransactSession, error) {
	return kgo.NewGroupTransactSession(connecting(bootstrap, options)...)
}

// A Sarama config that signs in with PLAIN.
func newConfig() *sarama.Config {
	config := sarama.NewConfig()
	if as := fromEnvironment(); as != nil {
		config.Net.TLS.Enable = true
		config.Net.TLS.Config = as.tls
		config.Net.SASL.Enable = true
		config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		config.Net.SASL.Version = sarama.SASLHandshakeV1
		config.Net.SASL.User = as.user
		config.Net.SASL.Password = as.password
	}
	return config
}
