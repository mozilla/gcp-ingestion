package com.mozilla.telemetry.decoder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Streams;
import com.mozilla.telemetry.ingestion.core.Constant.Attribute;
import com.mozilla.telemetry.util.Json;
import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.values.KV;

/**
 * This class is called in {@link ParsePayload} to check for known signatures of potentially
 * harmful data. The {@link #scrub(Map, ObjectNode)} method may throw an exception as a signal
 * to route the message to error output or to be dropped.
 */
public class MessageScrubber {

  private static final Map<String, String> IGNORED_NAMESPACES = ImmutableMap
      .<String, String>builder().put("com-turkcell-yaani", "1612933") //
      .put("org-mozilla-fenix-beta", "1612934") //
      .put("org-mozilla-vrbrowser-dev", "1614410") //
      .put("org-mozilla-fenix-performancetest", "1614412") //
      .put("org-mozilla-vrbrowser-wavevr", "1614411") //
      .put("org-mozilla-fogotype", "1635592") //
      .put("com-pumabrowser-pumabrowser", "1637055") //
      .put("org-mozilla-fenix-debug", "1614409") //
      .put("com-granitamalta-cloudbrowser", "1644200") //
      .put("org-mozilla-fenix-tm", "1638902") //
      .put("network-novak-iceweasel", "1662737") //
      .put("skipity-web-browser-ios", "1662737") //
      .put("com-abaqoo-fenix", "1669281") //
      .put("ai-laso-ios-insight", "1669280") //
      .put("org-mozilla-fennec-fdroid", "1669279") //
      .put("io-uc-browser-web", "1671993") //
      .put("org-torproject-torbrowser-alpha", "1671987") //
      .put("com-nationaledtech-spin", "1675135") //
      .put("org-mozilla-ios-Lockbox-CredentialProvider", "1679830") //
      .put("com-ucbrowser-indian-browser", "1682425") //
      .put("com-athena-equality-firefox", "1686088") //
      .put("com-authenticatedreality-fireios", "1686087") //
      .put("com-netsweeper-clientfilter-lgfl-homeprotect", "1686085") //
      .put("com-netsweeper-clientfilter-homeprotectbylgfl", "1804285") //
      .put("com-myie9-xf", "1684918") //
      .put("com-netsweeper-clientfilter-lgfl-socialblocked", "1688689") //
      .put("com-only4free-activate", "1687350") //
      .put("glean-js-tmp", "1689513") //
      .put("org-privacywall-browser", "1691468") //
      .put("org-mozilla-ios-lockbox-credentialprovider", "1695728") //
      .put("com-zibb-browser", "1698576") //
      .put("org-mozilla-firefox-betb", "1698579") //
      .put("org-mozilla-allanchain-firefox", "1698574") //
      .put("com-nationaledtech-spinbrowser", "1708753") //
      .put("com-netsweeper-clientfilter-netsweeper", "1708754") //
      .put("com-searchscene-ios", "1715101") //
      .put("org-geocomply-ios-fennec", "1711513") //
      .put("org-mozilla-vrbrowser-internal", "1715099") //
      .put("com-qwant-mobile", "1717450") //
      .put("io-github-forkmaintainers-iceraven", "1717479") //
      .put("artistscope-ios-artisbrowser", "1719343") //
      .put("com-luxxle-ios-fennec", "1719341") //
      .put("com-etiantian-pclass", "1719338") //
      .put("com-apple-dt-xctest-tool", "1732313") //
      .put("org-mozilla-feniy", "1732313") //
      .put("org-mozilla-felix", "1737633") //
      .put("browser-oceanhero", "1740091") //
      .put("com-qebrowser", "1740091") //
      .put("org-mozilla-sorizava-focus", "1740091") //
      .put("com-pando-pandobrowser", "1745742") //
      .put("com-wqty-browser", "1752883") //
      .put("com-valvesoftware-android-steam-community", "1754042") //
      .put("net-decentr-browser", "1754007") //
      .put("mozilla-lockbox", "1759183") //
      .put("org-you-ios-fennec", "1759182") //
      .put("org-mozilla-focut", "1759181") //
      .put("org-mozilla-feniz", "1761808") //
      .put("org-mozilla-firefox-betd", "1761809") //
      .put("org-mozilla-feniw", "1761811") //
      .put("net-chinaedu-crystal", "1767076") //
      .put("com-you-browser", "1767077") //
      .put("org-giveasyoulive-donationreminder", "1767078") //
      .put("org-mozilla-firefrd", "1777636") //
      .put("org-mozilla-firefox-betc", "1786344") //
      .put("com-max-browser", "1802981") //
      .put("com-differ-xiaoming", "1806484") //
      .put("org-cloudveil-android-browser", "1816487") //
      .put("com-abaqoo-browser", "1819142") //
      .put("orn-nomi-noma", "1820615") //
      .put("com-readboy-firefox", "1833203") //
      .put("website-carbon-ios-browser", "1833204") //
      .put("viu-politica", "1826535") //
      .put("com-freespoke-app", "1834366") //
      .put("com-ruiyi-testsystem", "1828562") //
      .put("org-mozilla-fenix-mod", "1835701") //
      .put("org-immersivel-firefox", "1841614") //
      .put("com-wheatleygroup-firefox", "1847643") //
      .put("com-work-custchrome", "1859282") //
      .put("com-mykarma-karmasearch", "1860820") //
      .put("org-mozilla-fennec-mylinux", "1863385") //
      .put("com-internet-smartphonebrowser", "1864572") //
      .put("com-ecosia-ecosiaapp", "1883854") //
      .put("com-ecosia-ecosiaapp-firefox", "1883854") //
      .put("org-luxxle-luxxle", "1884755") //
      .put("net-decentr-ios-browser", "1884754") //
      .put("com-immersivetranslate-immersive-translate-browser", "1884752") //
      .put("com-immersivetranslate-browser", "1884751") //
      .put("com-jio-web-ios", "1887756") //
      .put("com-pekobbrowser-unblocksites", "1896079") //
      .put("com-eusoft-trans-en", "1902673") //
      .put("com-goodtoolapps-zeus", "1907131") //
      .put("io-orbitmobile-firefox", "1919089") //
      .put("app-borderfree-borderfree", "1921529") //
      .put("com-ff2024-01-firefox", "1925612") //
      .put("org-mozilla-firefox-cp", "1925615") //
      .put("com-feifan-topvan", "1924135") //
      .put("com-feifan-chrome-ios-dev", "1930793") //
      .put("us-spotco-fennec-dos", "1938660") //
      .put("com-atomic-browser-ios-client", "1941536") //
      .put("org-lilo-browser-chrome-ios-herebedragons", "1947334") //
      .put("com-xyz-aba", "1952966") //
      .put("org-codesista-firefox-titan", "1953225") //
      .put("com-android-vending", "1955662") //
      .put("org-cloudnexus365-flonbrowser", "1955660") //
      .put("org-mozilla-limit", "1965334") //
      .put("com-edu-assistant", "1967600") //
      .put("com-log-edcationcloud", "1971192") //
      .put("djb-pengpenggop-aha", "1971191") //
      .put("com-immersivetranslate-browser-babel", "1971190") //
      .put("org-hexis-firefox", "1978366") //
      .put("org-global-glaxy", "1981558") //
      .put("org-mozilla-zxff", "1981560") //
      .put("com-dykt-main", "1987968") //
      .put("com-agci-acebrowser", "1987968") //
      .put("regrets-reporter-ucs", "1997452") //
      .put("regrets-reporter", "1997452") //
      .put("org-mozilla-ios-tiktok-reporter", "1997452") //
      .put("org-mozilla-tiktokreporter", "1997452") //
      .put("org-mozilla-ios-tiktok-reporter-tiktok-reportershare", "1997452") //
      .put("com-feifan-browser", "1999796") //
      .put("com-dykt-fenix", "1999797") //
      .put("com-credinet-app", "2002358") //
      .put("com-feifan-browserapp", "2002360") //
      .put("org-bspl-fox", "2002867") //
      .put("com-mohen-edu-firefox", "2007562") //
      .put("com-feifan-browserclient", "2007561") //
      .put("com-feifanx-abcclient", "2007560") //
      .put("com-feifanabc-xclient", "2008133") //
      .put("com-dykt-firefox", "2008135") //
      .put("org-lilo-mobile-android2020", "2013260") //
      .put("co-searcha-bistre", "2013260") //
      .put("com-buxue-student", "2024382") //
      .put("com-ziniao-smanager", "2032228") //
      .put("com-codeedge-childrenfence", "2034078") //
      .put("coverage", "SVCSE-4447") //
      .put("com-lk00-top", "2094874") //
      .put("app-lolifox-browser", "2101145") //
      .put("flowerbrowser-crashreporter", "2101146") //
      .put("com-whatsapp", "2101147") //
      .put("org-mozilla-firefoxxx", "2101148") //
      .put("com-kitsune-x-browser", "2109436") //
      .put("com-jinxun-liulanqiguasuu", "2109437") //
      .put("com-hyperdart-browser", "2109439") //
      .put("org-chaifox-nightly", "2109440") //
      .build();

  private static final Map<KV<String, String>, String> IGNORED_NAMESPACES_AND_DOCTYPES = ImmutableMap
      .<KV<String, String>, String>builder()
      .put(KV.of("firefox-desktop-background-defaultagent", "new-profile"), "2039430") //
      .put(KV.of("firefox-desktop-background-defaultagent", "use-counters"), "2039430") //
      .put(KV.of("firefox-desktop-background-defaultagent", "crash"), "2039430") //
      .put(KV.of("firefox-desktop-background-defaultagent", "pageload"), "2039430") //
      .put(KV.of("firefox-desktop-background-defaultagent", "temp-fog-initial-state"), "2039430") //
      .build();

  private static final Map<String, String> IGNORED_NAMESPACE_PREFIXES = ImmutableMap
      .<String, String>builder() //
      .put("com-feifan", "2010623") //
      .put("org-global-g", "2024379") //
      .put("org-global-wxc", "2037560") //
      .put("com-xiaobei-browser", "2039427") //
      .put("org-global-", "2042210") //
      .put("vifox-antidetect-cloud", "2089095") //
      .build();

  private static final Map<String, String> IGNORED_TELEMETRY_DOCTYPES = ImmutableMap
      .<String, String>builder().put("pioneer-study", "1631849") //
      .put("frecency-update", "1633525") //
      .put("saved-session", "1656910") //
      .put("modules", "DENG-8496") //
      .build();

  private static final ImmutableSet<String> FIREFOX_ONLY_DOCTYPES = ImmutableSet.of("event", "main",
      "modules");

  private static final Map<String, String> IGNORED_URIS = ImmutableMap.<String, String>builder()
      .put("/submit/sslreports", "1585144") //
      .put("/submit/sslreports/", "1585144") //
      .build();

  private static final String DESKTOP_REDACTED_SEARCH_CODE_VALUE = "other.scrubbed";
  private static final String MOBILE_REDACTED_SEARCH_CODE_VALUE = "other-scrubbed";

  // The key format is <provider>.in-content:[sap|sap-follow-on|organic]:[<code>|none]
  private static final Pattern DESKTOP_SEARCH_COUNTS_PATTERN = Pattern
      .compile("(?<prefix>[^.]+\\.in-content[:.][^:]+:)(?<code>.*)");

  // The key format is <provider>:[tagged|tagged-follow-on|organic]:[<code>|none]
  private static final Pattern DESKTOP_SEARCH_CONTENT_PATTERN = Pattern
      .compile("(?<prefix>[^:]+:[^:]+:)(?<code>.*)");

  // The key format is <provider>.in-content.[sap|sap-follow-on|organic].[<code>|none](.<channel>)?
  private static final Pattern MOBILE_SEARCH_CONTENT_PATTERN = Pattern
      .compile("(?<prefix>[^.]+\\.in-content\\.[^.]+\\.)(?<code>[^.]*)\\.?(?<channel>.*)");

  // TODO: Pull list from RemoteSettings.
  private static final Set<String> ALLOWED_DESKTOP_SEARCH_CODES = ImmutableSet.of("none",
      // Client-side sanitization will produce "other"
      "other",
      // Additional DDG-specific codes; ideally these would be marked as "none" for organic,
      // but to avoid additional pipeline complexity, we add them as allowed codes here;
      // see bug 1752239.
      "ha", "hs", "hz", "h_",
      // Values below are pulled from search-telemetry-v2.json as defined in
      // https://phabricator.services.mozilla.com/D136768
      // Longer-term, they will be available in RemoteSettings at:
      // https://firefox.settings.services.mozilla.com/v1/buckets/main/collections/search-telemetry-v2/records
      // Bing
      "MOZ2", "MOZ4", "MOZ5", "MOZA", "MOZB", "MOZD", "MOZE", "MOZI", "MOZL", "MOZM", "MOZO",
      "MOZR", "MOZT", "MOZW", "MOZX", "MZSL01", "MZSL02", "MZSL03", "MZTOF", "MZCP", "MZABT",
      "MZBDC",
      // Google
      "firefox-a", "firefox-b", "firefox-b-1", "firefox-b-ab", "firefox-b-1-ab", "firefox-b-d",
      "firefox-b-1-d", "firefox-b-e", "firefox-b-1-e", "firefox-b-m", "firefox-b-1-m",
      "firefox-b-o", "firefox-b-1-o", "firefox-b-lm", "firefox-b-1-lm", "firefox-b-lg",
      "firefox-b-huawei-h1611", "firefox-b-is-oem1", "firefox-b-oem1", "firefox-b-oem2",
      "firefox-b-tinno", "firefox-b-pn-wt", "firefox-b-pn-wt-us", "firefox-b-vv", "firefox-b-tf",
      "firefox-b-1-ar", "firefox-b-ar", "firefox-b-1-dt", "firefox-b-dt", "firefox-b-exp1",
      "lens-firefox-fcm", "linux-firefox-cm-re", "linux-firefox-ntp-re", "linux-firefox-o-re",
      "linux-firefoxmnt-cm-re", "linux-firefoxmnt-ntp-re", "linux-firefoxmnt-o-re",
      "macos-firefox-cm-re", "macos-firefox-ntp-re", "macos-firefox-o-re", "windows-firefox-cm-re",
      "windows-firefox-ntp-re", "windows-firefox-o-re", "ubuntu", "ubuntu-sn",
      // DuckDuckGo
      "ffab", "ffcm", "ffhp", "ffip", "ffit", "ffnt", "ffocus", "ffos", "ffsb", "fpas", "fpsa",
      "ftas", "ftsa", "lm", "newext",
      // Baidu
      "monline_dg", "monline_3_dg", "monline_4_dg", "monline_7_dg",
      // Ecosia
      "mzl", "813cf1dd", "16eeffc4",
      // Qwant
      "brz-moz", "ff_android", "ff_ios"
  // End copied desktop codes.
  );

  private static final Set<String> ALLOWED_MOBILE_SEARCH_CODES = ImmutableSet.<String>builder()
      .addAll(ALLOWED_DESKTOP_SEARCH_CODES) //
      // These Google codes are only relevant for mobile.
      .add("android-firefox-b-re", "android-firefox-cm-re", "android-firefox-msw-re",
          "android-firefox-o-re", "ios-firefox-b-re", "ios-firefox-cm-re", "ios-firefox-msw-re",
          "ios-firefox-o-re") //
      // These Baidu codes are only relevant for mobile.
      .add("1000969a", "1000969b") //
      .build()
      // Search codes are lowercased on mobile before sending to telemetry.
      .stream().map(String::toLowerCase) //
      // Codes that start with digits have "_" prepended before sending to telemetry.
      .map(s -> Character.isDigit(s.charAt(0)) ? "_" + s : s) //
      .collect(Collectors.toSet());

  private static final Set<String> ALLOWED_SEARCH_CHANNELS = ImmutableSet.of("ts");

  private static final Set<String> BUG_1751955_AFFECTED_NAMESPACES = ImmutableSet.of(
      "org-mozilla-firefox", "org-mozilla-firefox-beta", "org-mozilla-fenix",
      "org-mozilla-fenix-nightly", "org-mozilla-fennec-aurora", "org-mozilla-focus",
      "org-mozilla-focus-beta", "org-mozilla-focus-nightly", "org-mozilla-klar");

  // Document namespaces making up the fenix, focus_android, and klar_android app groupings, which
  // are the Android apps that report an uncaught Java exception in the crash ping; see
  // https://probeinfo.telemetry.mozilla.org/v2/glean/app-listings
  private static final Set<String> JAVA_EXCEPTION_AFFECTED_NAMESPACES = ImmutableSet.of(
      // fenix
      "org-mozilla-firefox", "org-mozilla-firefox-beta", "org-mozilla-fenix",
      "org-mozilla-fenix-nightly", "org-mozilla-fennec-aurora",
      // focus_android
      "org-mozilla-focus", "org-mozilla-focus-beta", "org-mozilla-focus-nightly",
      // klar_android
      "org-mozilla-klar");

  // Bug tracking removal of Java exception messages from the crash ping.
  private static final String JAVA_EXCEPTION_BUG = "2073281";

  // Bug tracking the move of these pings to OHTTP submission, which drops the client_info and
  // ping_info sections from their schemas.
  private static final String INFO_SECTIONS_BUG = "2074273";

  private static final Set<String> INFO_SECTIONS_REMOVED_DESKTOP_DOCTYPES = ImmutableSet
      .of("quick-suggest", "urlbar-keyword-exposure");

  // Document namespaces making up the fenix app grouping, which submits the suggest pings on
  // Android; see https://probeinfo.telemetry.mozilla.org/v2/glean/app-listings
  private static final Set<String> FENIX_NAMESPACES = ImmutableSet.of("org-mozilla-firefox",
      "org-mozilla-firefox-beta", "org-mozilla-fenix", "org-mozilla-fenix-nightly",
      "org-mozilla-fennec-aurora");

  private static final Set<String> INFO_SECTIONS_REMOVED_FENIX_DOCTYPES = ImmutableSet
      .of("fx-suggest", "fx-suggest-api");

  /**
   * Inspect the contents of the message to check for known signatures of potentially harmful data.
   *
   * <p>May throw an exception as a signal to route the message to error output or to be dropped.
   */
  public static void scrub(Map<String, String> attributes, ObjectNode json)
      throws MessageShouldBeDroppedException, AffectedByBugException {

    final String namespace = attributes.get(Attribute.DOCUMENT_NAMESPACE);
    final String docType = attributes.get(Attribute.DOCUMENT_TYPE);
    final String appName = attributes.get(Attribute.APP_NAME);
    final String appVersion = attributes.get(Attribute.APP_VERSION);
    final String appUpdateChannel = attributes.get(Attribute.APP_UPDATE_CHANNEL);
    final String appBuildId = attributes.get(Attribute.APP_BUILD_ID);
    // NOTE: these values may be null
    final String userAgent = attributes.get(Attribute.USER_AGENT);
    final String xTelemetryAgent = attributes.get(Attribute.X_TELEMETRY_AGENT);

    // Check for toxic data that should be dropped without sending to error output.
    if (ParseUri.TELEMETRY.equals(namespace) && "crash".equals(docType)
        && "nightly".equals(appUpdateChannel) && "20190719094503".equals(appBuildId) //
        && Optional.of(json) // payload.metadata.MozCrashReason
            .map(j -> j.path("payload").path("metadata").path("MozCrashReason").textValue())
            .filter(s -> s.contains("do not use eval with system privileges")) //
            .isPresent()) {
      throw new MessageShouldBeDroppedException("1567596");
    }
    if (ParseUri.TELEMETRY.equals(namespace) && "crash".equals(docType)
        && (("nightly".equals(appUpdateChannel)
            && (appVersion.startsWith("68") || appVersion.startsWith("69")))
            || ("beta".equals(appUpdateChannel) && appVersion.startsWith("68")))
        && Optional.of(json) // payload.metadata.RemoteType
            .map(j -> j.path("payload").path("metadata").path("RemoteType").textValue())
            .filter(s -> s.startsWith("webIsolated=")) //
            .isPresent()) {
      throw new MessageShouldBeDroppedException("1562011");
    }
    if (ParseUri.TELEMETRY.equals(namespace) && "bhr".equals(docType)
        && (appVersion.startsWith("68") || appVersion.startsWith("69")) //
        && Optional.of(json) // payload.hangs[].remoteType
            .map(j -> j.path("payload").path("hangs").elements()) //
            .map(Streams::stream).orElseGet(Stream::empty).map(j -> j.path("remoteType")) //
            .filter(JsonNode::isTextual) //
            .anyMatch(j -> j.textValue().startsWith("webIsolated="))) {
      throw new MessageShouldBeDroppedException("1562011");
    }
    if ("account-ecosystem".equals(docType)) {
      throw new MessageShouldBeDroppedException("1697602");
    }
    if ("firefox-desktop".equals(namespace) && "background-update".equals(docType)) {
      throw new MessageShouldBeDroppedException("1784911");
    }
    if ("firefox-desktop-background-update".equals(namespace)
        && "new-metric-capture-emulation".equals(docType)) {
      throw new MessageShouldBeDroppedException("1817821");
    }
    if (bug11464Affected(namespace, docType, json)) {
      throw new MessageShouldBeDroppedException("DENG-11464");
    }
    if (deng11758Affected(namespace, docType, json)) {
      throw new MessageShouldBeDroppedException("DENG-11758");
    }

    if (bug1712850Affected(attributes)) {
      if (json.hasNonNull("search_query") || json.hasNonNull("matched_keywords")) {
        throw new MessageShouldBeDroppedException("1712850");
      }
    }

    // Check for unwanted data; these messages aren't thrown out, but this class of errors will be
    // ignored for most pipeline monitoring.
    if (IGNORED_NAMESPACES.containsKey(namespace)) {
      throw new UnwantedDataException(IGNORED_NAMESPACES.get(namespace));
    }
    if (namespace != null) {
      for (String prefix : IGNORED_NAMESPACE_PREFIXES.keySet()) {
        if (namespace.startsWith(prefix)) {
          throw new UnwantedDataException(IGNORED_NAMESPACE_PREFIXES.get(prefix));
        }
      }
    }

    // Check for unwanted document types for a specific namespace.
    final KV<String, String> namespaceAndDocType = KV.of(namespace, docType);
    if (IGNORED_NAMESPACES_AND_DOCTYPES.containsKey(namespaceAndDocType)) {
      throw new UnwantedDataException(IGNORED_NAMESPACES_AND_DOCTYPES.get(namespaceAndDocType));
    }

    if (ParseUri.TELEMETRY.equals(namespace) && IGNORED_TELEMETRY_DOCTYPES.containsKey(docType)) {
      throw new UnwantedDataException(IGNORED_TELEMETRY_DOCTYPES.get(docType));
    }

    if ("FirefoxOS".equals(appName)) {
      throw new UnwantedDataException("1618684");
    }

    // These document types receive a significant number of pings with malformed `build_id`s due to
    // third-party builds where `appName != "Firefox"`
    if (ParseUri.TELEMETRY.equals(namespace) && FIREFOX_ONLY_DOCTYPES.contains(docType)
        && !"Firefox".equals(appName)) {
      throw new UnwantedDataException("1592010");
    }

    // Up to the v0.13 Glean enforces a particular user-agent string
    // that a rogue fuzzer is not abiding by
    // https://searchfox.org/mozilla-central/source/third_party/rust/glean-core/src/upload/request.rs#35,72-75
    // The Glean SDK stopped submitting a special user-agent after v44.0.0, sending that value
    // in the X-Telemetry-Agent header instead. We require one of the two to be valid;
    // see https://bugzilla.mozilla.org/show_bug.cgi?id=1766424
    if ("firefox-desktop".equals(namespace)) {
      boolean isValidGleanAgentOldStyle = Strings.nullToEmpty(userAgent).startsWith("Glean");
      boolean isValidGleanAgentNewStyle = Strings.nullToEmpty(xTelemetryAgent).startsWith("Glean");
      if (!isValidGleanAgentOldStyle && !isValidGleanAgentNewStyle) {
        throw new UnwantedDataException("1684980");
      }
    }

    if ("pageload-domain".equals(docType)) {
      throw new MessageShouldBeDroppedException("DENG-9045");
    }

    // Check for other signatures that we want to send to error output, but which should appear
    // in normal pipeline monitoring.
    if (bug1489560Affected(attributes, json)) {
      // See also https://bugzilla.mozilla.org/show_bug.cgi?id=1614428
      throw new AffectedByBugException("1489560");
    }

    // No such docType: default-browser-agent/1
    if ("default-browser-agent".equals(namespace) && "1".equals(docType)) {
      throw new UnwantedDataException("1626020");
    }

    // Redactions (message is altered, but allowed through).
    if (bug1602844Affected(attributes)) {
      json.path("events").elements().forEachRemaining(event -> {
        JsonNode eventMapValues = event.path(5);
        if (eventMapValues.has("fxauid")) {
          ((ObjectNode) eventMapValues).replace("fxauid", NullNode.getInstance());
        }
        markBugCounter("1602844");
      });
    }

    if (bug1162183Affected(attributes)) {
      JsonNode payload = json.path("payload");
      if (payload.has("slowSQL")) {
        ((ObjectNode) payload).remove("slowSQL");
        markBugCounter("1162183");
      }
    }

    if (bug1642386Affected(attributes)) {
      json.path("payload").path("syncs").elements().forEachRemaining(syncItem -> {
        syncItem.path("engines").elements().forEachRemaining(engine -> {
          ((ObjectNode) engine).remove("outgoing");
          markBugCounter("1642386");
        });
      });
    }

    if (ParseUri.TELEMETRY.equals(namespace) && "main".equals(docType)) {
      processForBug1751753(json);
    }

    if ("metrics".equals(docType) && namespace != null
        && BUG_1751955_AFFECTED_NAMESPACES.contains(namespace)) {
      processForBug1751955(json);
    }

    if ("crash".equals(docType) && namespace != null
        && JAVA_EXCEPTION_AFFECTED_NAMESPACES.contains(namespace)) {
      scrubJavaExceptionMessages(json);
    }

    if (infoSectionsRemoved(namespace, docType)) {
      removeInfoSections(json);
    }

    // Data collected prior to glean.js 0.17.0 is effectively useless.
    if (bug1733118Affected(namespace, docType, json)) {
      // See also https://bugzilla.mozilla.org/show_bug.cgi?id=1733118
      throw new AffectedByBugException("1733118");
    }

  }

  /**
   * Check the message URI against known URIs of messages with potentially harmful data.
   *
   * <p>May throw an exception as a signal to route the message to error output or to be dropped.
   */
  public static void scrubByUri(String uri) {
    if (IGNORED_URIS.containsKey(uri)) {
      throw new UnwantedDataException(IGNORED_URIS.get(uri));
    }
  }

  private static void markBugCounter(String bugNumber) {
    Metrics.counter(MessageScrubber.class, "bug_" + bugNumber).inc();
  }

  //// The set of exceptions thrown by MessageScrubber.

  /**
   * Base class for all exceptions thrown by this class.
   *
   * <p>Constructors are required to provide a bug number to aid interpretation of these
   * errors. The constructor also increments a per-bug counter metric.
   */
  abstract static class MessageScrubberException extends RuntimeException {

    MessageScrubberException(String bugNumber) {
      super(bugNumber);
      markBugCounter(bugNumber);
    }
  }

  /**
   * Special exception to signal that a message matches a specific signature that we know
   * is data we never wanted to ingest in the first place; we send to error output out of caution,
   * but pipeline monitoring will generally filter out this type of error.
   */
  static class UnwantedDataException extends MessageScrubberException {

    UnwantedDataException(String bugNumber) {
      super(bugNumber);
    }
  }

  /**
   * Special exception to signal that a message is affected by a specific bug and should
   * be written to error output.
   */
  static class AffectedByBugException extends MessageScrubberException {

    AffectedByBugException(String bugNumber) {
      super(bugNumber);
    }
  }

  /**
   * Special exception class that signals that a given message should not be sent
   * downstream to either success or error output.
   */
  static class MessageShouldBeDroppedException extends MessageScrubberException {

    MessageShouldBeDroppedException(String bugNumber) {
      super(bugNumber);
    }
  }

  //// Private methods for checking for specific bug signatures.

  // see bug 1489560
  private static boolean bug1489560Affected(Map<String, String> attributes, ObjectNode json) {
    final String affectedClientId = "c0ffeec0-ffee-c0ff-eec0-ffeec0ffeec0";
    Map<String, String> tempAttributes = Maps.newHashMap();
    ParsePayload.addClientIdFromPayload(tempAttributes, json);

    return affectedClientId.equals(tempAttributes.get(Attribute.CLIENT_ID));
  }

  // See bug 1603487 for discussion of affected versions, etc.
  @VisibleForTesting
  static boolean bug1602844Affected(Map<String, String> attributes) {
    return ParseUri.TELEMETRY.equals(attributes.get(Attribute.DOCUMENT_NAMESPACE))
        && "focus-event".equals(attributes.get(Attribute.DOCUMENT_TYPE))
        && "Lockbox".equals(attributes.get(Attribute.APP_NAME))
        && attributes.get(Attribute.APP_VERSION) != null
        && ("1.7.0".equals(attributes.get(Attribute.APP_VERSION))
            || attributes.get(Attribute.APP_VERSION).matches("^1\\.[0-6][0-9.]*"));
  }

  // See bug 1162183 for discussion of affected versions, etc.
  @VisibleForTesting
  static boolean bug1162183Affected(Map<String, String> attributes) {
    final ImmutableSet<String> affectedDocumentTypes = ImmutableSet.of("first-shutdown", "main",
        "saved-session");

    return ParseUri.TELEMETRY.equals(attributes.get(Attribute.DOCUMENT_NAMESPACE))
        && affectedDocumentTypes.contains(attributes.get(Attribute.DOCUMENT_TYPE))
        && attributes.get(Attribute.APP_VERSION) != null
        && attributes.get(Attribute.APP_VERSION).matches("^([0-3][0-9]|4[0-1])\\..*"); // >= 41
  }

  // See bug 1642386 for discussion of affected versions, etc.
  @VisibleForTesting
  static boolean bug1642386Affected(Map<String, String> attributes) {
    return ParseUri.TELEMETRY.equals(attributes.get(Attribute.DOCUMENT_NAMESPACE))
        && attributes.get(Attribute.DOCUMENT_TYPE).equals("sync")
        && attributes.get(Attribute.APP_VERSION) != null
        && attributes.get(Attribute.APP_VERSION).matches("^([0-9]|[0-2][0-7])\\..*"); // <= 27
  }

  // See bug 1712850
  @VisibleForTesting
  static boolean bug1712850Affected(Map<String, String> attributes) {
    return "contextual-services".equals(attributes.get(Attribute.DOCUMENT_NAMESPACE))
        && "quicksuggest-impression".equals(attributes.get(Attribute.DOCUMENT_TYPE));
  }

  // A resolved DLL name in a third-party-modules ping should either be a bare file name or a path
  // rooted at one of these environment variables. Anything else that still contains a path
  // separator is treated as an unsanitized path. See DENG-11464.
  private static final Set<String> DENG_11464_ALLOWED_DLL_PATH_PREFIXES = ImmutableSet
      .of("%programfiles%\\", "%programfiles% (x86)\\", "%systemroot%\\", "%temp%\\");

  private static boolean bug11464Affected(String namespace, String docType, ObjectNode json) {
    if (!ParseUri.TELEMETRY.equals(namespace) || !"third-party-modules".equals(docType)) {
      return false;
    }
    boolean windows = Optional
        .ofNullable(json.path("environment").path("system").path("os").path("name").textValue())
        .filter(name -> name.startsWith("Windows")).isPresent();
    if (!windows) {
      return false;
    }
    return Streams.stream(json.path("payload").path("modules").elements()) //
        .map(module -> module.path("resolvedDllName")) //
        .filter(JsonNode::isTextual) //
        .map(JsonNode::textValue) //
        .anyMatch(MessageScrubber::isUnsanitizedDllPath);
  }

  private static boolean isUnsanitizedDllPath(String resolvedDllName) {
    if (resolvedDllName.indexOf('\\') < 0) {
      return false;
    }
    String lower = resolvedDllName.toLowerCase();
    return DENG_11464_ALLOWED_DLL_PATH_PREFIXES.stream().noneMatch(lower::startsWith);
  }

  // See DENG-11758.
  private static final Set<String> DENG_11758_AFFECTED_APP_BUILDS = ImmutableSet.of(
      "20260410211335", "20260411091926", "20260411211605", "20260412075731", "20260413091642",
      "20260413220854", "20260414085455", "20260414211344", "20260415040720", "20260415154314",
      "20260415212114", "20260416093720", "20260416155948");

  private static boolean deng11758Affected(String namespace, String docType, ObjectNode json) {
    return "firefox-desktop-background-defaultagent".equals(namespace)
        && "default-agent".equals(docType) && DENG_11758_AFFECTED_APP_BUILDS
            .contains(ParsePayload.getGleanClientInfo(json).path("app_build").asText(""));
  }

  // See bug 1733118 for discussion of affected versions, etc.
  private static boolean bug1733118Affected(String namespace, String docType, ObjectNode json) {
    return "mozillavpn".equals(namespace) && "main".equals(docType)
        && ParsePayload.getGleanClientInfo(json).path("telemetry_sdk_build").asText("")
            .matches("0[.]([0-9]|1[0-6])[.].*"); // < 0.17
  }

  // See bug 1751753 for explanation of context.
  private static void processForBug1751753(ObjectNode json) {
    // Sanitize keys in the SEARCH_COUNTS histogram.
    JsonNode searchCounts = json.path("payload").path("keyedHistograms").path("SEARCH_COUNTS");
    if (searchCounts.isObject()) {
      sanitizeDesktopSearchKeys((ObjectNode) searchCounts, DESKTOP_SEARCH_COUNTS_PATTERN);
    }

    // Sanitize keys in browser.search.content.* keyed scalars.
    json.path("payload").path("processes").path("parent").path("keyedScalars") //
        .fields().forEachRemaining(entry -> {
          if (entry.getKey().startsWith("browser.search.content.") && entry.getValue().isObject()) {
            sanitizeDesktopSearchKeys((ObjectNode) entry.getValue(),
                DESKTOP_SEARCH_CONTENT_PATTERN);
          }
        });
  }

  private static void sanitizeDesktopSearchKeys(ObjectNode searchNode, Pattern pattern) {
    Lists.newArrayList(searchNode.fieldNames()).forEach(name -> {
      Matcher match = pattern.matcher(name);
      if (match.matches()) {
        final String prefix = match.group("prefix");
        final String code = match.group("code");
        if (!ALLOWED_DESKTOP_SEARCH_CODES.contains(code)) {
          // Search code is not recognized; redact the value.
          String newKey = prefix + DESKTOP_REDACTED_SEARCH_CODE_VALUE;
          JsonNode value = searchNode.remove(name);
          searchNode.set(newKey, value);
          markBugCounter("1751753");
        }
      }
    });
  }

  // See bug 1751955 for explanation of context.
  private static void processForBug1751955(ObjectNode json) {
    // Sanitize keys in browser.search.* labeled counters.
    json.path("metrics").path("labeled_counter") //
        .fields().forEachRemaining(entry -> {
          if (entry.getKey().startsWith("browser.search.") && entry.getValue().isObject()) {
            sanitizeMobileSearchKeys((ObjectNode) entry.getValue());
          }
        });
  }

  // Java exception messages may contain arbitrary strings pulled from the crashing app's state, so
  // they must not be persisted. There are two places in an Android crash ping that carry them:
  //
  // - The `crash.java_exception` object metric, which is structured JSON in the payload. Version
  // 0 of that structure held the messages in `messages`, version 1 holds them in
  // `throwables[].message`; both are removed here because old clients may still submit
  // version 0.
  // - The `meta.annotations` object metric, which is `{"source": "<serialized JSON>"}` holding
  // the raw crash annotations. The `JavaException` annotation inside it is itself a serialized
  // JSON string, so both levels are parsed, scrubbed, and re-serialized. This metric only
  // started being submitted in Firefox 155, by
  // https://bugzilla.mozilla.org/show_bug.cgi?id=2049744.
  //
  // See https://bugzilla.mozilla.org/show_bug.cgi?id=2073281 and the JavaException entry in
  // toolkit/crashreporter/CrashAnnotations.yaml for the structure versions.
  private static void scrubJavaExceptionMessages(ObjectNode json) {
    final JsonNode objectMetrics = json.path("metrics").path("object");

    if (removeJavaExceptionMessages(objectMetrics.path("crash.java_exception"))) {
      markBugCounter(JAVA_EXCEPTION_BUG);
    }

    final JsonNode annotations = objectMetrics.path("meta.annotations");
    if (!annotations.isObject()) {
      return;
    }
    final JsonNode source = annotations.path("source");
    if (source.isTextual()) {
      scrubSerializedAnnotations((ObjectNode) annotations);
    } else if (source.isObject() && scrubJavaExceptionAnnotation((ObjectNode) source)) {
      // Tolerate source arriving as structured JSON rather than a serialized string.
      markBugCounter(JAVA_EXCEPTION_BUG);
    }
  }

  /**
   * Scrub {@code meta.annotations} in its declared shape, where {@code source} is a string
   * holding the serialized raw crash annotations.
   */
  private static void scrubSerializedAnnotations(ObjectNode annotations) {
    final ObjectNode source;
    try {
      source = Json.readObjectNode(annotations.path("source").textValue());
    } catch (IOException e) {
      // We know this field can carry exception messages but cannot parse it to remove them
      // surgically, so drop it entirely rather than risk persisting them.
      annotations.remove("source");
      markUnparseableJavaExceptionCounter("source");
      return;
    }

    if (scrubJavaExceptionAnnotation(source)) {
      annotations.put("source", Json.asString(source));
      markBugCounter(JAVA_EXCEPTION_BUG);
    }
  }

  /**
   * Remove exception messages from the {@code JavaException} annotation of a parsed annotations
   * object, returning whether anything was changed.
   */
  private static boolean scrubJavaExceptionAnnotation(ObjectNode source) {
    final JsonNode javaException = source.path("JavaException");

    if (javaException.isTextual()) {
      // The raw annotation is a string containing serialized JSON.
      try {
        ObjectNode parsed = Json.readObjectNode(javaException.textValue());
        if (removeJavaExceptionMessages(parsed)) {
          source.put("JavaException", Json.asString(parsed));
          return true;
        }
        return false;
      } catch (IOException e) {
        // As above, drop what we cannot scrub surgically.
        source.remove("JavaException");
        markUnparseableJavaExceptionCounter("java_exception");
        return true;
      }
    }

    return removeJavaExceptionMessages(javaException);
  }

  private static void markUnparseableJavaExceptionCounter(String suffix) {
    Metrics.counter(MessageScrubber.class, "bug_" + JAVA_EXCEPTION_BUG + "_unparseable_" + suffix)
        .inc();
  }

  /**
   * Remove every known Java exception message field from {@code javaException}, returning whether
   * anything was removed.
   */
  private static boolean removeJavaExceptionMessages(JsonNode javaException) {
    if (!javaException.isObject()) {
      return false;
    }
    boolean modified = false;

    // Version 0 of the structure: {"messages": [...], "stack": [...]}
    if (((ObjectNode) javaException).remove("messages") != null) {
      modified = true;
    }

    // Version 1 of the structure: {"throwables": [{"message": ..., "type_name": ..., ...}]}
    for (JsonNode throwable : javaException.path("throwables")) {
      if (throwable.isObject() && ((ObjectNode) throwable).remove("message") != null) {
        modified = true;
      }
    }

    // Sentry-shaped payload: {"exception": {"values": [{"stacktrace": {"value": ...}}]}}
    for (JsonNode value : javaException.path("exception").path("values")) {
      JsonNode stacktrace = value.path("stacktrace");
      if (stacktrace.isObject() && ((ObjectNode) stacktrace).remove("value") != null) {
        modified = true;
      }
    }

    return modified;
  }

  // Whether the ping identified by this namespace and doc type has moved to OHTTP submission and
  // therefore no longer declares the info sections; the suggest pings are named differently on
  // desktop and on Android.
  private static boolean infoSectionsRemoved(String namespace, String docType) {
    if ("firefox-desktop".equals(namespace)) {
      return INFO_SECTIONS_REMOVED_DESKTOP_DOCTYPES.contains(docType);
    }
    return FENIX_NAMESPACES.contains(namespace)
        && INFO_SECTIONS_REMOVED_FENIX_DOCTYPES.contains(docType);
  }

  // These pings are submitted via OHTTP, so they no longer declare the Glean client_info and
  // ping_info sections and their schemas set additionalProperties to false. Older clients still
  // send those sections, which would otherwise fail schema validation and land in the error
  // table, so we remove them here; note that MessageScrubber runs ahead of validation in
  // ParsePayload. This can be dropped once the affected versions are no longer reporting; the bug
  // counter tracks how many pings still carry the sections.
  //
  // See https://bugzilla.mozilla.org/show_bug.cgi?id=2074273
  private static void removeInfoSections(ObjectNode json) {
    boolean removedClientInfo = json.remove("client_info") != null;
    boolean removedPingInfo = json.remove("ping_info") != null;
    if (removedClientInfo || removedPingInfo) {
      markBugCounter(INFO_SECTIONS_BUG);
    }
  }

  private static void sanitizeMobileSearchKeys(ObjectNode searchNode) {
    Lists.newArrayList(searchNode.fieldNames()).forEach(name -> {
      Matcher match = MOBILE_SEARCH_CONTENT_PATTERN.matcher(name);
      if (match.matches()) {
        String prefix = match.group("prefix");
        String code = match.group("code");
        String channel = match.group("channel");
        boolean codeIsValid = ALLOWED_MOBILE_SEARCH_CODES.contains(code);
        boolean channelIsValid = Strings.isNullOrEmpty(channel)
            || ALLOWED_SEARCH_CHANNELS.contains(channel);
        if (codeIsValid && channelIsValid) {
          // Key is valid, so no rewrite is needed and we can return early.
          return;
        }

        // Sanitize the code and channel as needed.
        String newKey;
        if (codeIsValid) {
          newKey = prefix + code;
          if (ALLOWED_SEARCH_CHANNELS.contains(channel)) {
            // Channel is an optional field; we include it only if it's a known value.
            // See related client-side implementation in
            // https://github.com/mozilla-mobile/android-components/pull/11622
            newKey = String.format("%s.%s", newKey, channel);
          }
        } else {
          newKey = prefix + MOBILE_REDACTED_SEARCH_CODE_VALUE;
        }
        JsonNode value = searchNode.remove(name);
        searchNode.set(newKey, value);
        markBugCounter("1751955");
      }
    });
  }

}
