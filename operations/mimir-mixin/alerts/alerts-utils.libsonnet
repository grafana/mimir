(import '../utils.libsonnet') {
  // The alert name is prefixed with the product name (eg. AlertName -> MimirAlertName).
  alertName(name)::
    $._config.alert_product + name,

  jobMatcher(job)::
    '%s=~"%s%s"' % [$._config.per_job_label, $._config.alert_job_prefix, formatJobForQuery(job)],

  jobNotMatcher(job)::
    '%s!~"%s%s"' % [$._config.per_job_label, $._config.alert_job_prefix, formatJobForQuery(job)],

  // Some job matchers have Grafana variables that only makes sense in
  // dashboards, not alerts.
  local stripDashboardVars(job) = std.strReplace(job, '$read_compartment', ''),

  local formatJobForQuery(job) =
    if std.isArray(job) then '(%s)' % std.join('|', std.map(stripDashboardVars, job))
    else if std.isString(job) then stripDashboardVars(job)
    else error 'expected job "%s" to be a string or an array, but it is type "%s"' % [job, std.type(job)],

  // Adds a "read_compartment" label with the ID parsed out of the "-rc-<id>" suffix of sourceLabel, if present.
  withReadCompartmentLabel(query, sourceLabel=$._config.per_job_label)::
    'label_replace(%s, "read_compartment", "$1", "%s", ".*-rc-([0-9]+)")' % [query, sourceLabel],

  withRunbookURL(url_format, groups)::
    local update_rule(rule) =
      if std.objectHas(rule, 'alert')
      then rule {
        annotations+: {
          runbook_url: url_format % std.asciiLower(rule.alert),
        },
      }
      else rule;
    [
      group {
        rules: [
          update_rule(alert)
          for alert in group.rules
        ],
      }
      for group in groups
    ],

  // Turns an alert name into a short sentence for the summary annotation,
  // for example "MimirKVStoreFailure" into "Mimir KV store failure.".
  // The first word (the product) and acronyms keep their case.
  alertSummaryFromName(name)::
    local chars = std.stringChars(name);
    local n = std.length(chars);
    local isUpper(c) = c >= 'A' && c <= 'Z';
    local isLower(c) = c >= 'a' && c <= 'z';
    local isDigit(c) = c >= '0' && c <= '9';
    local startsWord(i) =
      i > 0 && isUpper(chars[i]) && (
        isLower(chars[i - 1]) || isDigit(chars[i - 1]) ||
        (isUpper(chars[i - 1]) && i + 1 < n && isLower(chars[i + 1]))
      );
    local starts = [0] + [i for i in std.range(1, n - 1) if startsWord(i)];
    local ends = starts[1:] + [n];
    local words = [std.join('', chars[starts[w]:ends[w]]) for w in std.range(0, std.length(starts) - 1)];
    local isAcronym(word) = std.length(word) > 1 && std.asciiUpper(word) == word;
    // Words that the case rules above get wrong.
    local fixups = {
      TSDBWAL: 'TSDB WAL',
      cpu: 'CPU',
      gc: 'GC',
      go: 'Go',
      kafka: 'Kafka',
      keda: 'KEDA',
      zpdb: 'ZPDB',
    };
    local formatted = [words[0]] + [
      local w = if isAcronym(word) then word else std.asciiLower(word);
      std.get(fixups, w, w)
      for word in words[1:]
    ];
    std.join(' ', formatted) + '.',

  withExtraLabelsAnnotations(groups)::
    local update_rule(rule) =
      if std.objectHas(rule, 'alert')
      then rule {
        // Alerts without a summary annotation get one built from the alert name.
        // The summary/description convention is what many notification templates
        // and integrations expect, while these alerts carry their text in "message".
        annotations+: (
          if std.objectHas(rule.annotations, 'summary') then {}
          else { summary: $.alertSummaryFromName(rule.alert) }
        ) + $._config.alert_extra_annotations,
        labels+: $._config.alert_extra_labels,
      }
      else rule;
    [
      group {
        rules: [
          update_rule(rule)
          for rule in group.rules
        ],
      }
      for group in groups
    ],

  histogramLabels(labels, histogram_type, nhcb=false)::
    assert histogram_type == 'native' || histogram_type == 'classic';
    labels { histogram: histogram_type } +
    (if histogram_type == 'native' && nhcb then {
       buckets: 'custom',
     } else {}),

  // Returns the absolute URL of a dashboard for use in alert annotations.
  // Includes query parameters to preserve time range and map alert labels to dashboard variables.
  // The Dashboard UID is dynamically computed from the filename (same as dashboard definitions).
  // Returns null if externalGrafanaURLPrefix is empty (disables dashboard links).
  // Usage: externalDashboardURL('mimir-writes.json')
  externalDashboardURL(filename)::
    if $._config.externalGrafanaURLPrefix != '' then
      local base_url = '%s/d/%s/%s' % [
        $._config.externalGrafanaURLPrefix,
        std.md5(filename),
        std.strReplace(filename, '.json', ''),
      ];
      // Generate var-<label>={{ $labels.<label> }} for each cluster label
      local var_params = std.join(
        '&',
        std.map(
          function(label) 'var-%s={{ $labels.%s }}' % [label, label],
          $._config.cluster_labels
        )
      );
      '%s?%s' % [base_url, var_params]
    else
      null,

  // Returns an object with dashboard_url field if externalGrafanaURLPrefix is configured, empty object otherwise.
  // Use this to conditionally add dashboard_url to alert annotations.
  // Usage: annotations: { message: '...' } + $.dashboardURLAnnotation('mimir-writes.json')
  dashboardURLAnnotation(filename)::
    local url = $.externalDashboardURL(filename);
    if url != null then { dashboard_url: url } else {},

  // Adds a single dashboard URL to all alerts in the groups that don't already have one.
  // This is useful for component-specific alert files where all alerts should link to the same dashboard.
  // Skips adding dashboard_url if externalGrafanaURLPrefix is empty.
  // Usage: withDashboardURL('mimir-alertmanager.json', alertGroups)
  withDashboardURL(dashboard_filename, groups)::
    local dashboard_url = $.externalDashboardURL(dashboard_filename);
    local update_rule(rule) =
      if std.objectHas(rule, 'alert') && !std.objectHas(rule.annotations, 'dashboard_url') && dashboard_url != null
      then rule {
        annotations+: {
          dashboard_url: dashboard_url,
        },
      }
      else rule;

    [
      group {
        rules: [
          update_rule(rule)
          for rule in group.rules
        ],
      }
      for group in groups
    ],
}
