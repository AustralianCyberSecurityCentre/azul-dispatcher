package cmd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	bedSet "github.com/AustralianCyberSecurityCentre/azul-bedrock/v13/gosrc/settings"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/events/provider"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/kvprovider"
	"github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/restapi"
	st "github.com/AustralianCyberSecurityCentre/azul-dispatcher.git/settings"
	prometheusmetrics "github.com/deathowl/go-metrics-prometheus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rcrowley/go-metrics"
	"github.com/spf13/cobra"
)

// shutdownTimeout bounds how long in-flight requests may run after a stop signal.
// It is below the default Kubernetes termination grace period of 30 seconds,
// which leaves time to close the Kafka producers before the process is killed.
const shutdownTimeout = 25 * time.Second

// serveCmd represents the serve command
var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "Launch the dispatcher server",
	Long:  `Starts the main HTTP server and binds to Kafka.`,
	Args:  cobra.NoArgs,
	Run: func(cmd *cobra.Command, args []string) {
		ctx, cancelFunc := context.WithCancel(context.Background())
		defer cancelFunc()

		// Disable or enable extendedKafkaMetrics
		if st.Events.EnableExtendedKafkaMetrics {
			prometheusClient := prometheusmetrics.NewPrometheusProvider(
				metrics.DefaultRegistry, "dispatcher", "sarama", prometheus.DefaultRegisterer, 1*time.Second)
			go prometheusClient.UpdatePrometheusMetrics()
		} else {
			metrics.UseNilMetrics = true
		}

		qprov, err := provider.NewSaramaProvider(st.Events.Kafka.Endpoint, ctx)
		if err != nil {
			panic(err)
		}
		kvprov, err := kvprovider.NewRedisProviders()
		if err != nil {
			fmt.Println("Error creating redis client:", err)
			os.Exit(1)
		}

		dp := restapi.NewDispatcher(qprov, kvprov, ctx)

		// Kafka consumers use ctx, so it is cancelled only after the dispatcher has stopped.
		sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stopSignals()
		go func() {
			<-sigCtx.Done()
			// Restore the default behaviour so a second signal exits immediately.
			stopSignals()
		}()

		// FUTURE use viper in cobra to allow overriding of ListenAddr/other settings
		ln, err := net.Listen("tcp", st.Settings.ListenAddr)
		if err != nil {
			log.Fatal(err)
		}
		srv := &http.Server{Handler: dp.Router}
		if err := serveUntilDone(sigCtx, srv, ln, dp.Stop, shutdownTimeout); err != nil {
			log.Fatal(err)
		}
		bedSet.Logger.Info().Msg("dispatcher shutdown complete")
	},
}

// serveUntilDone serves HTTP requests on ln until ctx is done, then shuts down in order.
// It stops accepting connections, waits up to timeout for in-flight requests and then calls stop.
// stop runs after the handlers return, so a request cannot publish to a closed Kafka producer.
// An error from Serve is returned without calling stop.
func serveUntilDone(ctx context.Context, srv *http.Server, ln net.Listener, stop func(), timeout time.Duration) error {
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	bedSet.Logger.Info().Dur("timeout", timeout).Msg("stop signal received, waiting for in-flight requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		bedSet.Logger.Warn().Err(err).Msg("requests still running after the shutdown timeout, closing their connections")
		_ = srv.Close()
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		bedSet.Logger.Warn().Err(err).Msg("http server error during shutdown")
	}

	stop()
	return nil
}

func init() {
	rootCmd.AddCommand(serveCmd)
}
