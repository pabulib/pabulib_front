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
    new Chart(canvas, config);
  }

  function bar(id, rows, { horizontal = false, color = indigo, money = false } = {}) {
    const opts = options();
    opts.indexAxis = horizontal ? 'y' : 'x';
    const category = horizontal ? 'y' : 'x';
    const value = horizontal ? 'x' : 'y';
    opts.scales = {
      [category]: { grid: { display: false }, ticks: { autoSkip: !horizontal, maxRotation: 0, callback: function (v) {
        const label = this.getLabelForValue(v);
        return horizontal && label.length > 29 ? `${label.slice(0, 28)}…` : label;
      } } },
      [value]: { beginAtZero: true, grid: { color: grid }, ticks: { callback: v => `${money ? '€' : ''}${compact.format(v)}` } },
    };
    opts.plugins.tooltip.callbacks = {
      title: items => rows[items[0].dataIndex].label,
      label: item => money ? euro.format(item.raw) : full.format(item.raw),
    };
    renderChart(id, {
      type: 'bar',
      data: {
        labels: rows.map(row => row.label),
        datasets: [{ data: rows.map(row => row.value), backgroundColor: color, borderRadius: 4, maxBarThickness: 26 }],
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

  const voteTypes = series.vote_types;
  const doughnutOptions = options();
  doughnutOptions.cutout = '65%';
  doughnutOptions.plugins.legend = { display: true, position: 'bottom', labels: { boxWidth: 12, padding: 14 } };
  const typeTotal = voteTypes.reduce((sum, row) => sum + row.value, 0);
  doughnutOptions.plugins.tooltip.callbacks = {
    label: item => `${item.label}: ${full.format(item.raw)} files (${(100 * item.raw / typeTotal).toFixed(1)}%)`,
  };
  renderChart('chartTypes', {
    type: 'doughnut',
    data: {
      labels: voteTypes.map(row => row.label),
      datasets: [{ data: voteTypes.map(row => row.value), backgroundColor: voteTypes.map((_, i) => palette[i % palette.length]), borderWidth: 2, borderColor: '#fff' }],
    },
    options: doughnutOptions,
  }, voteTypes);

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
})();
