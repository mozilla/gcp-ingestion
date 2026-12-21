package com.mozilla.telemetry.decoder;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.net.InetAddresses;
import com.mozilla.telemetry.ingestion.core.Constant.Attribute;
import com.mozilla.telemetry.ingestion.core.schema.PipelineMetadataStore;
import com.mozilla.telemetry.ingestion.core.schema.PipelineMetadataStore.PipelineMetadata;
import com.mozilla.telemetry.ingestion.core.schema.SchemaNotFoundException;
import com.mozilla.telemetry.metrics.PerDocTypeCounter;
import com.mozilla.telemetry.schema.SchemaStoreSingletonFactory;
import com.mozilla.telemetry.transforms.PubsubConstraints;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.commons.lang3.StringUtils;

public class ParseProxy extends PTransform<PCollection<PubsubMessage>, PCollection<PubsubMessage>> {

  public static ParseProxy of(@Nullable String schemasLocation) {
    return new ParseProxy(schemasLocation);
  }

  /////////

  private final String schemasLocation;

  private transient PipelineMetadataStore metadataStore;

  private ParseProxy(@Nullable String schemasLocation) {
    this.schemasLocation = schemasLocation;
  }

  @VisibleForTesting
  class Fn extends DoFn<PubsubMessage, PubsubMessage> {

    @Setup
    public void setup() {
      if (schemasLocation != null) {
        metadataStore = SchemaStoreSingletonFactory.getPipelineMetadataStore(schemasLocation);
      }
    }

    @ProcessElement
    public void processElement(@Element PubsubMessage rawMessage,
        OutputReceiver<PubsubMessage> out) {
      // Prevent null pointer exception
      final PubsubMessage message = PubsubConstraints.ensureNonNull(rawMessage);

      // Copy attributes
      final Map<String, String> attributes = new HashMap<>(message.getAttributeMap());

      // Set by the Fastly WAF; always remove it so this client IP isn't propagated downstream
      final String rawClientIp = StringUtils
          .trimToNull(attributes.remove(Attribute.X_INGESTION_CLIENT_IP));
      // Geo and ISP lookups do a DNS lookup for any value that isn't an IP literal, and
      // direct clients can set this header, so ignore values that aren't IPs.
      final String clientIp;
      if (rawClientIp != null && !InetAddresses.isInetAddress(rawClientIp)) {
        PerDocTypeCounter.inc(attributes, "fastly_path_invalid_client_ip");
        clientIp = null;
      } else {
        clientIp = rawClientIp;
      }

      // Set by the Fastly WAF with the client's TLS version and cipher. Fastly terminates client
      // TLS, so the x_lb_tags set by Google's load balancer only describe the Fastly -> load
      // balancer connection; replace them so x_lb_tags keeps describing the client connection.
      // Fastly sends them in the load balancer's format, so the result looks the same as for direct
      // requests. The value isn't trimmed, so plain HTTP keeps the ", " shape.
      final String clientTls = attributes.remove(Attribute.X_INGESTION_CLIENT_TLS);
      if (StringUtils.isNotBlank(clientTls)) {
        attributes.put(Attribute.X_LB_TAGS, clientTls + ", v2");
      }

      Optional.ofNullable(attributes.get(Attribute.X_FORWARDED_FOR))
          .map(v -> Arrays.stream(v.split("\\s*,\\s*")).filter(StringUtils::isNotBlank)
              .collect(Collectors.toList()))
          .ifPresent(xff -> {
            // Google's load balancer will append the immediate sending client IP and a global
            // forwarding rule IP to any existing content in X-Forwarded-For as documented in:
            // https://cloud.google.com/load-balancing/docs/https/#components
            //
            // Our nginx setup will then append google's load balancer IP.
            //
            // In practice, many of the "first" addresses are bogus or internal, so remove load
            // balancer entries and downstream transforms will read the immediate sending client
            // IP from the end of the list.
            if (xff.size() > 1) {
              // Remove load balancer IP
              xff.remove(xff.size() - 1);
              // Remove global forwarding rule IP
              xff.remove(xff.size() - 1);
            }

            // Requests through our Fastly WAF carry X-Ingestion-Client-IP; remove the Fastly
            // hops so downstream transforms read the real client IP from the end. We use our own
            // header name rather than Fastly-Client-IP, which other Fastly services may already
            // be sending us. Requests sent directly to the load balancer have no such header and
            // are unaffected, so both paths can be served while the WAF is rolled out.
            if (clientIp != null) {
              PerDocTypeCounter.inc(attributes, "fastly_path");
              // Our WAF sets X-Ingestion-Client-IP only on the first Fastly hop, so it is the
              // client IP even when shielding adds a second Fastly hop. Fastly appends it to
              // X-Forwarded-For, so drop every entry after its last occurrence: that removes
              // the Fastly edge and shield IPs however many hops there were.
              final int clientIndex = xff.lastIndexOf(clientIp);
              if (clientIndex >= 0) {
                xff.subList(clientIndex + 1, xff.size()).clear();
              } else {
                // Fastly didn't append the client IP, e.g. for plain HTTP, since Fastly only
                // appends it for TLS connections: drop the Fastly edge IP and append the client
                // IP so downstream transforms read it from the end.
                PerDocTypeCounter.inc(attributes, "fastly_path_client_ip_not_in_xff");
                if (!xff.isEmpty()) {
                  xff.remove(xff.size() - 1);
                }
                xff.add(clientIp);
              }
            } else {
              PerDocTypeCounter.inc(attributes, "direct_path");
            }

            if (schemasLocation != null) {
              // Remove trailing entries as indicated by metadata
              try {
                final Integer geoipSkipEntries = metadataStore.getSchema(attributes)
                    .geoip_skip_entries();
                if (geoipSkipEntries != null) {
                  for (int i = 0; i < geoipSkipEntries && xff.size() > 0; i++) {
                    xff.remove(xff.size() - 1);
                  }
                }
              } catch (SchemaNotFoundException ignore) {
                // this function is not allowed to fail, so ignore the lack of schema
              }
            }

            attributes.put(Attribute.X_FORWARDED_FOR, String.join(",", xff));
          });

      // Monitor pings that declare the ohttp uploader capability. Submissions that went through
      // the OHTTP gateway carry no User-Agent header, so one that has it was submitted directly,
      // e.g. by an older client, and GeoIspLookup and GeoCityLookup use the client's real IP.
      if (declaresOhttp(attributes)) {
        PerDocTypeCounter.inc(attributes, "ohttp_declared");
        if (attributes.containsKey(Attribute.USER_AGENT)) {
          PerDocTypeCounter.inc(attributes, "ohttp_declared_direct_submission");
        }
      }

      // Remove unused ip from attributes
      attributes.remove(Attribute.REMOTE_ADDR);

      // Remove null attributes because the coder can't handle them.
      attributes.values().removeIf(Objects::isNull);

      // Return new message.
      out.output(new PubsubMessage(message.getPayload(), attributes));
    }

    private boolean declaresOhttp(Map<String, String> attributes) {
      if (schemasLocation == null) {
        return false;
      }
      try {
        final PipelineMetadata meta = metadataStore.getSchema(attributes);
        return meta.uploader_capabilities() != null
            && meta.uploader_capabilities().contains("ohttp");
      } catch (SchemaNotFoundException ignore) {
        // this function is not allowed to fail, so ignore the lack of schema
        return false;
      }
    }
  }

  @Override
  public PCollection<PubsubMessage> expand(PCollection<PubsubMessage> input) {
    return input.apply(ParDo.of(new Fn()));
  }
}
