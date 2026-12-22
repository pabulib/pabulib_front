(() => {
  const series = JSON.parse(document.getElementById('stats-series').textContent);
  const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });
  const full = new Intl.NumberFormat('en', { maximumFractionDigits: 0 });
  const euro = new Intl.NumberFormat('en', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 });
  const indigo = '#4f46e5';
  const sky = '#0284c7';
  const teal = '#0d9488';
  const palette = ['#4f46e5', '#0d9488', '#0284c7', '#f59e0b', '#a855f7', '#64748b'];
  const grid = 'rgba(148, 163, 184, 0.19)';

  Chart.defaults.font.family = 'system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif';
  Chart.defaults.font.size = 11;
  Chart.defaults.color = '#475569';
  Chart.defaults.borderColor = grid;

  function options() {
    return {
      responsive: true,
      maintainAspectRatio: false,
      animation: false,
      plugins: {
        legend: { display: false },
        tooltip: { backgroundColor: '#0f172a', padding: 10, titleFont: { size: 12 }, bodyFont: { size: 12 } },
      },
    };
  }

  function renderChart(id, config, rows) {
    const canvas = document.getElementById(id);
    if (!rows.length) {
      const message = document.createElement('p');
      message.textContent = 'No data available.';
      message.className = 'text-sm text-slate-500';
      canvas.replaceWith(message);
      return;
    }
    return new Chart(canvas, config);
  }

  function bar(id, rows, { horizontal = false, color = indigo, money = false, records = false, percent = false, allLabels = false } = {}) {
    const total = rows.reduce((sum, row) => sum + row.value, 0);
    const opts = options();
    opts.indexAxis = horizontal ? 'y' : 'x';
    const category = horizontal ? 'y' : 'x';
    const value = horizontal ? 'x' : 'y';
    opts.scales = {
      [category]: { grid: { display: false }, ticks: { autoSkip: !horizontal && !allLabels, maxRotation: allLabels ? 45 : 0, callback: function (v) {
        const label = this.getLabelForValue(v);
        return horizontal && label.length > 29 ? `${label.slice(0, 28)}…` : label;
      } } },
      [value]: { beginAtZero: true, grid: { color: grid }, ticks: { callback: v => percent ? `${v}%` : `${money ? '€' : ''}${compact.format(v)}` } },
    };
    opts.plugins.tooltip.callbacks = {
      title: items => rows[items[0].dataIndex].label,
      label: item => {
        const count = rows[item.dataIndex].value;
        if (money) return euro.format(count);
        if (records || percent) return `${full.format(count)} records (${total ? (100 * count / total).toFixed(1) : '0.0'}%)`;
        return full.format(count);
      },
    };
    return renderChart(id, {
      type: 'bar',
      data: {
        labels: rows.map(row => row.label),
        datasets: [{ data: rows.map(row => percent && total ? 100 * row.value / total : row.value), backgroundColor: color, borderRadius: 4, maxBarThickness: 26 }],
      },
      options: opts,
    }, rows);
  }

  bar('chartYear', series.files_per_year);
  bar('chartVotesYear', series.votes_per_year, { color: sky });
  bar('chartTopCities', series.top_cities_by_votes, { horizontal: true, color: sky });
  bar('chartBudgetYear', series.budget_per_year_eur, { money: true, color: teal });
  bar('chartBudgetCountry', series.budget_per_country_eur, { horizontal: true, money: true, color: teal });
  bar('chartFeatures', series.data_features, { horizontal: true, color: sky });

  const ruleRows = series.rules.slice(0, 8);
  if (series.rules.length > 8) {
    ruleRows.push({ label: 'Other rules', value: series.rules.slice(8).reduce((sum, row) => sum + row.value, 0) });
  }
  bar('chartRules', ruleRows, { horizontal: true });

  const growth = series.library_growth;
  const growthOptions = options();
  growthOptions.scales = {
    x: { grid: { display: false }, ticks: { maxTicksLimit: 7, maxRotation: 0 } },
    y: { beginAtZero: true, grid: { color: grid }, ticks: { callback: v => compact.format(v) } },
  };
  growthOptions.plugins.tooltip.callbacks = { label: item => `${full.format(item.raw)} files` };
  renderChart('chartGrowth', {
    type: 'line',
    data: {
      labels: growth.map(row => row.label),
      datasets: [{ data: growth.map(row => row.value), backgroundColor: 'rgba(79,70,229,.09)', borderColor: indigo, borderWidth: 2, pointRadius: growth.length === 1 ? 4 : 0, pointHoverRadius: 5, fill: true, stepped: 'after' }],
    },
    options: growthOptions,
  }, growth);

  function doughnut(id, rows, unit) {
    const opts = options();
    opts.cutout = '65%';
    opts.plugins.legend = { display: true, position: 'bottom', labels: { boxWidth: 12, padding: 14 } };
    const total = rows.reduce((sum, row) => sum + row.value, 0);
    opts.plugins.tooltip.callbacks = {
      label: item => `${item.label}: ${full.format(item.raw)} ${unit} (${(100 * item.raw / total).toFixed(1)}%)`,
    };
    renderChart(id, {
      type: 'doughnut',
      data: {
        labels: rows.map(row => row.label),
        datasets: [{ data: rows.map(row => row.value), backgroundColor: rows.map((_, i) => palette[i % palette.length]), borderWidth: 2, borderColor: '#fff' }],
      },
      options: opts,
    }, rows);
  }
  doughnut('chartTypes', series.vote_types, 'files');

  const points = series.votes_projects_scatter;
  const scatterOptions = options();
  scatterOptions.scales = {
    x: { type: 'logarithmic', title: { display: true, text: 'Projects' }, ticks: { callback: v => compact.format(v), maxTicksLimit: 7 } },
    y: { type: 'logarithmic', title: { display: true, text: 'Vote records' }, ticks: { callback: v => compact.format(v), maxTicksLimit: 7 } },
  };
  scatterOptions.plugins.tooltip.callbacks = {
    title: items => items[0].raw.label,
    label: item => `${full.format(item.parsed.x)} projects · ${full.format(item.parsed.y)} vote records`,
  };
  renderChart('chartVotesProjects', {
    type: 'scatter',
    data: { datasets: [{ data: points, backgroundColor: 'rgba(2, 132, 199, .3)', borderColor: 'rgba(2, 132, 199, .6)', borderWidth: 0.6, pointRadius: 3, pointHoverRadius: 5 }] },
    options: scatterOptions,
  }, points);
  const behavior = series.behavior;
  if (!behavior || !behavior.behavior_records) return;

  function selectableHistogram(id, controlId, sampleId, groups, sampleText, color) {
    const select = document.getElementById(controlId);
    const sample = document.getElementById(sampleId);
    if (!groups.length) {
      select.disabled = true;
      renderChart(id, {}, []);
      return;
    }
    groups.forEach((group, i) => select.add(new Option(group.label, String(i))));
    let chart;
    function update() {
      const group = groups[Number(select.value)];
      if (chart) chart.destroy();
      sample.textContent = sampleText(group);
      chart = bar(id, group.rows, { color, records: true, allLabels: true });
    }
    select.addEventListener('change', update);
    update();
  }

  function stackedShare(id, rows, segments) {
    const opts = options();
    opts.indexAxis = 'y';
    opts.scales = {
      x: { stacked: true, min: 0, max: 100, grid: { color: grid }, ticks: { callback: value => `${value}%` } },
      y: { stacked: true, grid: { display: false } },
    };
    opts.plugins.legend = { display: true, position: 'bottom', labels: { boxWidth: 12, padding: 10 } };
    opts.plugins.tooltip.callbacks = {
      title: items => `${rows[items[0].dataIndex].label} · ${full.format(rows[items[0].dataIndex].total)} records`,
      label: item => {
        const row = rows[item.dataIndex];
        const segment = segments[item.datasetIndex];
        return `${segment.label}: ${full.format(row[segment.key])} (${(100 * row[segment.key] / row.total).toFixed(1)}%)`;
      },
    };
    const percentages = {
      id: 'stackedPercentages',
      afterDatasetsDraw(chart) {
        const ctx = chart.ctx;
        ctx.save();
        ctx.font = '600 11px system-ui, sans-serif';
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        chart.data.datasets.forEach((dataset, i) => {
          if (!chart.isDatasetVisible(i)) return;
          ctx.fillStyle = segments[i].color === '#cbd5e1' ? '#334155' : '#fff';
          chart.getDatasetMeta(i).data.forEach((element, j) => {
            const { x, base, y } = element.getProps(['x', 'base', 'y'], true);
            const label = `${dataset.data[j].toFixed(1)}%`;
            if (Math.abs(x - base) >= ctx.measureText(label).width + 8) ctx.fillText(label, (x + base) / 2, y);
          });
        });
        ctx.restore();
      },
    };
    renderChart(id, {
      type: 'bar',
      plugins: [percentages],
      data: {
        labels: rows.map(row => row.label),
        datasets: segments.map(segment => ({ label: segment.label, backgroundColor: segment.color, data: rows.map(row => 100 * row[segment.key] / row.total), maxBarThickness: 30, borderWidth: 0 })),
      },
      options: opts,
    }, rows);
  }

  selectableHistogram('chartBallotLength', 'ballotType', 'ballotLengthSample', behavior.ballot_lengths, group => {
    const one = group.rows.find(row => row.label === '1')?.value || 0;
    return `${full.format(group.total)} records; ${(100 * one / group.total).toFixed(1)}% record one project.`;
  }, indigo);

  stackedShare('chartOutcomeSupport', behavior.outcomes, [
    { key: 'at', label: 'At least one selected project', color: teal },
    { key: 'below', label: 'No selected project', color: '#cbd5e1' },
  ]);

  if (document.getElementById('chartPointCap')) {
    const caps = behavior.point_caps.map(row => ({ ...row, label: `${row.label}${row.shared_district ? '*' : ''}` }));
    const segments = [{ key: 'at', label: 'At file limit', color: teal }, { key: 'below', label: 'Below file limit', color: '#cbd5e1' }];
    if (caps.some(row => row.above > 0)) segments.push({ key: 'above', label: 'Above file limit', color: '#e11d48' });
    stackedShare('chartPointCap', caps, segments);
    const pointGroups = behavior.point_totals.map(group => ({ ...group, label: `${group.label}${caps.some(cap => cap.cap === group.cap && cap.shared_district) ? '*' : ''}` }));
    selectableHistogram('chartPointTotal', 'pointCap', 'pointTotalSample', pointGroups, group => `${full.format(group.total)} cumulative records with this file limit.`, sky);
  }

  bar('chartAges', behavior.ages, { color: sky, percent: true, allLabels: true });
  doughnut('chartSex', behavior.sex, 'records');
  doughnut('chartMethods', behavior.methods, 'records');
})();
