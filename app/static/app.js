(function(){
  const $ = (s)=>document.querySelector(s);
  const $$ = (s)=>Array.from(document.querySelectorAll(s));
  
  // State
  let currentOffset = 0;
  let limit = 50;
  let isLoading = false;
  let hasMore = true;
  let totalCount = 0;
  let selectedFiles = new Set();
  let excludedFiles = new Set();
  let updateURLTimeout = null;
  let combinations = [];
  let isSelectAllActive = false;
  let cityToSlug = {};
  let slugToCity = {};
  let availabilityRequestId = 0;
  let filterPickers = {};
  let optionCounts = {
    country: {},
    city: {},
    year: {},
    type: {},
    rule: {}
  };
  const LARGE_SELECTION_HINT_THRESHOLD = 300;
  const FILTER_PICKER_TOP_LIMIT = 10;
  
  // Elements
  const container = document.getElementById('downloadForm');
  const sentinel = document.getElementById('sentinel');
  const countEl = $('#count');
  
  // Initialize totalCount from DOM if available
  if (countEl && countEl.textContent) {
      const parsed = parseInt(countEl.textContent.replace(/\D/g, ''), 10);
      if (!isNaN(parsed)) {
          totalCount = parsed;
      }
  }
  const selectAll = $('#selectAll');
  const downloadBtn = $('#downloadBtn');
  const searchClearBtn = $('#searchClear');
  const filtersPanel = document.getElementById('filtersPanel');
  const openFiltersBtn = document.getElementById('openFilters');
  const closeFiltersBtn = document.getElementById('closeFilters');
  let filtersBackdrop = null;
  
  // Filters
  const filters = {
    search: $('#search'),
    country: $('#filterCountry'),
    city: $('#filterCity'),
    year: $('#filterYear'),
    votesMin: $('#votesMin'),
    votesMax: $('#votesMax'),
    projectsMin: $('#projectsMin'),
    projectsMax: $('#projectsMax'),
    lenMin: $('#lenMin'),
    lenMax: $('#lenMax'),
    type: $('#filterType'),
    rule: $('#filterRule'),
    excludeFully: $('#excludeFully'),
    excludeExperimental: $('#excludeExperimental'),
    requireGeo: $('#requireGeo'),
    requireBeneficiaries: $('#requireBeneficiaries'),
    requireCategory: $('#requireCategory'),
    requireNew: $('#requireNew'),
    orderBy: $('#orderBy'),
    orderDir: $('#orderDir')
  };

  // Helper to get filter values
  function getFilterValues() {
    return {
      search: filters.search ? filters.search.value.trim() : '',
      country: filters.country ? filters.country.value : '',
      city: filters.city ? filters.city.value : '',
      year: filters.year ? filters.year.value : '',
      votes_min: filters.votesMin ? filters.votesMin.value : '',
      votes_max: filters.votesMax ? filters.votesMax.value : '',
      projects_min: filters.projectsMin ? filters.projectsMin.value : '',
      projects_max: filters.projectsMax ? filters.projectsMax.value : '',
      len_min: filters.lenMin ? filters.lenMin.value : '',
      len_max: filters.lenMax ? filters.lenMax.value : '',
      type: filters.type ? filters.type.value : '',
      rule: filters.rule ? filters.rule.value : '',
      exclude_fully: filters.excludeFully ? filters.excludeFully.checked : false,
      exclude_experimental: filters.excludeExperimental ? filters.excludeExperimental.checked : false,
      require_geo: filters.requireGeo ? filters.requireGeo.checked : false,
      require_beneficiaries: filters.requireBeneficiaries ? filters.requireBeneficiaries.checked : false,
      require_category: filters.requireCategory ? filters.requireCategory.checked : false,
      require_new: filters.requireNew ? filters.requireNew.checked : false,
      order_by: filters.orderBy ? filters.orderBy.value : 'quality',
      order_dir: filters.orderDir ? (filters.orderDir.dataset.dir || 'desc') : 'desc'
    };
  }

  function isFileSelected(fileName) {
    if (!fileName) return false;
    return isSelectAllActive ? !excludedFiles.has(fileName) : selectedFiles.has(fileName);
  }

  function isAnyFilterActive() {
    return countActiveFilters() > 0;
  }

  function countActiveFilters() {
    const v = getFilterValues();
    let n = 0;
    if (v.search) n++;
    if (v.country) n++;
    if (v.city) n++;
    if (v.year) n++;
    if (v.votes_min || v.votes_max) n++;
    if (v.projects_min || v.projects_max) n++;
    if (v.len_min || v.len_max) n++;
    if (v.type) n++;
    if (v.rule) n++;
    if (v.exclude_fully) n++;
    if (v.exclude_experimental) n++;
    if (v.require_geo) n++;
    if (v.require_beneficiaries) n++;
    if (v.require_category) n++;
    if (v.require_new) n++;
    return n;
  }

  function updateFilterBadge() {
    const n = countActiveFilters();
    const badge = document.getElementById('filterBadge');
    if (badge) {
      badge.textContent = n > 0 ? n : '';
      badge.classList.toggle('visible', n > 0);
    }
    if (openFiltersBtn) openFiltersBtn.classList.toggle('active', n > 0);
    const clearBtn = document.getElementById('filtersClear');
    if (clearBtn) {
      clearBtn.textContent = n > 0 ? `Clear filters (${n})` : 'Clear filters';
      clearBtn.disabled = n === 0;
    }
    const drawerClear = document.getElementById('drawerClearAll');
    if (drawerClear) {
      drawerClear.textContent = n > 0 ? `Clear all filters (${n})` : 'Clear all filters';
    }
  }

  function updateSearchClearButton() {
    if (!searchClearBtn || !filters.search) return;
    searchClearBtn.hidden = !filters.search.value;
  }

  const pickerConfigs = {
    orderBy: {
      enhanced: false,
      showCounts: false
    },
    country: {
      enhanced: false,
      showCounts: false,
      defaultLabel: 'All countries',
    },
    city: {
      enhanced: true,
      showCounts: true,
      defaultLabel: 'All cities',
      emptyLabel: 'Any city',
      searchPlaceholder: 'Search city',
      topHeading: 'Top cities',
      availableHeading: 'Available cities',
      showAllLabel: 'Show all cities',
      showFewerLabel: 'Show fewer cities'
    },
    year: {
      enhanced: false,
      showCounts: false,
      defaultLabel: 'All years',
    },
    type: {
      enhanced: false,
      showCounts: false,
      defaultLabel: 'Any type',
    },
    rule: {
      enhanced: false,
      showCounts: false,
      defaultLabel: 'Any rule',
    }
  };

  function getPickerCount(key, value) {
    const raw = (optionCounts[key] || {})[value];
    const count = Number(raw);
    return Number.isFinite(count) ? count : 0;
  }

  function getPickerOptions(key, query = '', showAll = false) {
    const picker = filterPickers[key];
    const config = pickerConfigs[key] || {};
    if (!picker || !picker.select) return [];
    const normalizedQuery = query.trim().toLocaleLowerCase();
    const selectedValue = picker.select.value;
    const options = Array.from(picker.select.options)
      .map(opt => ({
        value: opt.value,
        label: opt.dataset.baseLabel || opt.textContent || opt.value,
        count: config.showCounts ? getPickerCount(key, opt.value) : 0,
        disabled: opt.disabled
      }));

    if (!config.enhanced) {
      return options;
    }

    const filledOptions = options.filter(item => item.value);

    if (normalizedQuery) {
      return filledOptions
        .filter(item => item.label.toLocaleLowerCase().includes(normalizedQuery))
        .sort((a, b) => Number(a.disabled) - Number(b.disabled) || a.label.localeCompare(b.label));
    }

    const visible = filledOptions
      .sort((a, b) => Number(a.disabled) - Number(b.disabled) || (b.count - a.count) || a.label.localeCompare(b.label))
      .slice(0, showAll ? undefined : FILTER_PICKER_TOP_LIMIT);

    if (selectedValue && !visible.some(item => item.value === selectedValue)) {
      const selected = filledOptions.find(item => item.value === selectedValue);
      if (selected) visible.unshift(selected);
    }

    return visible;
  }

  function setPickerValue(key, value, shouldNotify = true) {
    const picker = filterPickers[key];
    if (!picker || !picker.select) return;
    picker.select.value = value || '';
    renderPicker(key);
    closePicker(key);
    if (shouldNotify) {
      picker.select.dispatchEvent(new Event('change', { bubbles: true }));
    }
  }

  function closePicker(key) {
    const picker = filterPickers[key];
    if (!picker) return;
    picker.root.classList.remove('open');
    picker.button.setAttribute('aria-expanded', 'false');
  }

  function closeAllPickers(exceptKey = '') {
    Object.keys(filterPickers).forEach(key => {
      if (key !== exceptKey) closePicker(key);
    });
  }

  function openPicker(key) {
    const picker = filterPickers[key];
    if (!picker) return;
    closeAllPickers(key);
    picker.root.classList.add('open');
    picker.button.setAttribute('aria-expanded', 'true');
    if (picker.search) picker.search.value = '';
    picker.showAll = false;
    renderPicker(key);
    if (picker.search) setTimeout(() => picker.search.focus(), 0);
  }

  function renderPicker(key) {
    const picker = filterPickers[key];
    const config = pickerConfigs[key];
    if (!picker || !config || !picker.select) return;
    const selectedOption = picker.select.selectedOptions[0];
    const selectedLabel = selectedOption
      ? (selectedOption.dataset.baseLabel || selectedOption.textContent || selectedOption.value)
      : config.defaultLabel;
    const selectedCount = config.showCounts && selectedOption && selectedOption.value ? getPickerCount(key, selectedOption.value) : 0;
    picker.label.textContent = selectedLabel;
    picker.count.textContent = selectedCount ? String(selectedCount) : '';
    picker.root.classList.toggle('has-value', Boolean(picker.select.value));

    const query = picker.search ? picker.search.value || '' : '';
    const isSearching = Boolean(query.trim());
    const availableCount = Array.from(picker.select.options).filter(opt => opt.value && !opt.disabled).length;
    const items = getPickerOptions(key, query, picker.showAll);
    const emptyActive = !picker.select.value;
    const isShortList = availableCount <= FILTER_PICKER_TOP_LIMIT;

    picker.list.innerHTML = '';
    picker.list.classList.toggle('show-all', picker.showAll && !isSearching);

    if (config.enhanced) {
      const emptyButton = document.createElement('button');
      emptyButton.type = 'button';
      emptyButton.className = `filter-picker-option${emptyActive ? ' active' : ''}`;
      emptyButton.dataset.value = '';
      emptyButton.innerHTML = `<span>${config.emptyLabel}</span>`;
      picker.list.appendChild(emptyButton);
    }

    if (config.enhanced && !isSearching && !isShortList) {
      const toggle = document.createElement('button');
      toggle.type = 'button';
      toggle.className = 'filter-picker-toggle';
      toggle.dataset.action = 'toggle-all-options';
      toggle.textContent = picker.showAll ? config.showFewerLabel : `${config.showAllLabel} (${availableCount})`;
      picker.list.appendChild(toggle);
    }

    if (config.enhanced && !isSearching && !isShortList) {
      const heading = document.createElement('div');
      heading.className = 'filter-picker-heading';
      heading.textContent = picker.showAll ? config.availableHeading : config.topHeading;
      picker.list.appendChild(heading);
    }

    items.forEach(item => {
      const button = document.createElement('button');
      button.type = 'button';
      button.className = `filter-picker-option${item.value === picker.select.value ? ' active' : ''}${item.disabled ? ' unavailable' : ''}`;
      button.dataset.value = item.value;
      button.disabled = Boolean(item.disabled);
      button.setAttribute('aria-disabled', item.disabled ? 'true' : 'false');
      const count = config.showCounts && item.count ? `<span class="filter-picker-option-count">${item.count}</span>` : '';
      button.innerHTML = `<span>${escapeHtml(item.label)}</span>${count}`;
      picker.list.appendChild(button);
    });

    if (config.enhanced && isSearching && items.length === 0) {
      const empty = document.createElement('div');
      empty.className = 'filter-picker-empty';
      empty.textContent = 'No matching options';
      picker.list.appendChild(empty);
    }
  }

  function renderAllPickers() {
    Object.keys(filterPickers).forEach(renderPicker);
  }

  function initFilterPicker(key, select) {
    const config = pickerConfigs[key];
    if (!select || !config || filterPickers[key]) return;
    const root = document.createElement('div');
    root.className = `filter-picker filter-picker-${key}${config.enhanced ? ' filter-picker-enhanced' : ''}`;
    root.innerHTML = `
      <button type="button" class="filter-picker-button" aria-haspopup="listbox" aria-expanded="false">
        <span class="filter-picker-value"></span>
        <span class="filter-picker-count"></span>
      </button>
      <div class="filter-picker-popover">
        ${config.enhanced ? `<input class="filter-picker-search" type="search" placeholder="${config.searchPlaceholder}" autocomplete="off">` : ''}
        <div class="filter-picker-list" role="listbox"></div>
      </div>
    `;
    select.classList.add('filter-picker-native');
    select.insertAdjacentElement('afterend', root);

    const picker = {
      root,
      select,
      showAll: false,
      button: root.querySelector('.filter-picker-button'),
      label: root.querySelector('.filter-picker-value'),
      count: root.querySelector('.filter-picker-count'),
      search: root.querySelector('.filter-picker-search'),
      list: root.querySelector('.filter-picker-list')
    };
    filterPickers[key] = picker;

    picker.root.addEventListener('click', (event) => {
      event.stopPropagation();
    });
    picker.button.addEventListener('click', () => {
      if (picker.root.classList.contains('open')) closePicker(key);
      else openPicker(key);
    });
    if (picker.search) {
      picker.search.addEventListener('input', () => renderPicker(key));
      picker.search.addEventListener('keydown', (event) => {
        if (event.key === 'Escape') {
          closePicker(key);
          picker.button.focus();
        }
        if (event.key === 'Enter') {
          const first = picker.list.querySelector('.filter-picker-option');
          if (first) setPickerValue(key, first.dataset.value || '');
        }
      });
    }
    picker.list.addEventListener('click', (event) => {
      const toggle = event.target.closest('[data-action="toggle-all-options"]');
      if (toggle) {
        picker.showAll = !picker.showAll;
        renderPicker(key);
        return;
      }
      const option = event.target.closest('.filter-picker-option');
      if (!option) return;
      setPickerValue(key, option.dataset.value || '');
    });

    select.addEventListener('change', () => renderPicker(key));
    renderPicker(key);
  }

  function initFilterPickers() {
    initFilterPicker('orderBy', filters.orderBy);
    initFilterPicker('country', filters.country);
    initFilterPicker('city', filters.city);
    initFilterPicker('year', filters.year);
    initFilterPicker('type', filters.type);
    initFilterPicker('rule', filters.rule);
  }

  document.addEventListener('click', () => {
    closeAllPickers();
  });

  function updateDrawerFooter() {
    const el = document.getElementById('drawerResultsCount');
    if (el) el.textContent = totalCount;
  }

  function escapeHtml(text) {
    if (text == null) return '';
    return String(text)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }

  function renderCheckerBadge(t) {
    if (!t || !t.show_checker_badge || !t.checker_short_label) return '';
    const tooltip = escapeHtml(t.checker_tooltip || 'Checker result available.');
    return `<span class="checker-ribbon checker-${escapeHtml(t.checker_status)}" data-tooltip="${tooltip}" aria-label="${tooltip}">${escapeHtml(t.checker_short_label)}</span>`;
  }

  let checkerTip = null, hideCheckerTipT = null;
  function getCheckerTip() {
    if (checkerTip) return checkerTip;
    checkerTip = document.createElement('div');
    checkerTip.className = 'checker-tip';
    document.body.appendChild(checkerTip);
    checkerTip.addEventListener('mouseenter', ()=>{ if(hideCheckerTipT){ clearTimeout(hideCheckerTipT); hideCheckerTipT=null; } });
    checkerTip.addEventListener('mouseleave', ()=> scheduleCheckerTipHide());
    return checkerTip;
  }
  function scheduleCheckerTipHide() {
    if (hideCheckerTipT) clearTimeout(hideCheckerTipT);
    hideCheckerTipT = setTimeout(() => {
      if (checkerTip) checkerTip.classList.remove('show');
    }, 180);
  }
  function showCheckerTip(anchor) {
    const text = (anchor && anchor.dataset && anchor.dataset.tooltip) ? anchor.dataset.tooltip : '';
    if (!text) return;
    const tip = getCheckerTip();
    if (hideCheckerTipT) { clearTimeout(hideCheckerTipT); hideCheckerTipT = null; }
    tip.textContent = text;
    tip.classList.add('show');

    const r = anchor.getBoundingClientRect();
    const tipRect = tip.getBoundingClientRect();
    const top = Math.max(8, r.top - tipRect.height - 12);
    const left = Math.min(
      window.innerWidth - tipRect.width - 8,
      Math.max(8, r.right - tipRect.width)
    );
    tip.style.top = `${top}px`;
    tip.style.left = `${left}px`;
  }

  function slugifyText(text) {
    if (text == null) return '';
    return String(text)
      .normalize('NFD')
      .replace(/[\u0300-\u036f]/g, '')
      .toLowerCase()
      .trim()
      .replace(/[^a-z0-9]+/g, '-')
      .replace(/-+/g, '-')
      .replace(/^-|-$/g, '');
  }

  function toCityUrlValue(cityValue) {
    if (!cityValue) return cityValue;
    return cityToSlug[cityValue] || slugifyText(cityValue) || cityValue;
  }

  function fromCityUrlValue(cityParam) {
    if (!cityParam) return cityParam;
    if (slugToCity[cityParam]) return slugToCity[cityParam];
    if (cityToSlug[cityParam]) return cityParam;
    if (!filters.city) return cityParam;

    const exact = Array.from(filters.city.options).find(opt => opt.value === cityParam);
    if (exact) return exact.value;

    const norm = slugifyText(cityParam);
    if (!norm) return cityParam;
    const byNorm = Array.from(filters.city.options).find(opt => slugifyText(opt.value) === norm);
    return byNorm ? byNorm.value : cityParam;
  }

  // Render a single tile
  function renderTile(t) {
    // Helper for tags
    let tags = '';
    // Removed country/city/year tags to match server-side rendering
    if (t.is_new) tags += `<span class="tag new" title="Added within the last 6 months">NEW</span>`;
    if (t.has_geo) tags += `<span class="tag geo" title="Dataset includes project coordinates">Geo</span>`;
    if (t.has_category) tags += `<span class="tag category" title="Dataset includes project categories">Cat</span>`;
    if (t.has_beneficiaries) tags += `<span class="tag beneficiaries" title="Dataset includes project beneficiaries">Ben</span>`;

    // Helper for vote type
    let voteTypeHtml = escapeHtml(t.vote_type || '');
    const vt = (t.vote_type || '').toLowerCase();
    if (vt === 'approval') {
        voteTypeHtml = `app.`;
        if (t.approval_knapsack) voteTypeHtml += `, <code>knapsack</code>`;
        else if (t.approval_k_label) voteTypeHtml += `, <code>${escapeHtml(t.approval_k_label)}</code>`;
    } else if (vt === 'ordinal') {
        voteTypeHtml = `ord.`;
        if (t.ordinal_k_label) voteTypeHtml += `, <code>${escapeHtml(t.ordinal_k_label)}</code>`;
    } else if (vt === 'cumulative') {
        voteTypeHtml = `cml.`;
        if (t.cumulative_points_label) voteTypeHtml += `, <code>${escapeHtml(t.cumulative_points_label)}</code>`;
    }

    // Helper for budget
    let budgetHtml = '';
    if (t.budget) {
        if (t.currency) {
            budgetHtml = escapeHtml(t.budget.replace(t.currency, '').replace('€','').replace('$','').trim());
        } else {
            budgetHtml = escapeHtml(t.budget.replace('€','').replace('$','').trim());
        }
    }
    // Note: currency is in header in original template, but here we put it in grid too? 
    // Original: <div>Budget{% if t.currency %} {{ t.currency }}{% endif %}</div>
    // Original grid value: {{ t.budget|replace... }}
    
    const isSelected = isFileSelected(t.file_name);

    const dataAttrs = `
        data-title="${escapeHtml(t.title)}"
        data-webpage="${escapeHtml(t.webpage_name)}"
        data-desc="${escapeHtml(t.description)}"
        data-file="${escapeHtml(t.file_name)}"
        data-comments="${escapeHtml((t.comments || []).join(' '))}"
        data-country="${escapeHtml(t.country)}"
        data-city="${escapeHtml(t.city)}"
        data-year="${escapeHtml(t.year)}"
        data-votes="${t.num_votes_raw != null ? t.num_votes_raw : ''}"
        data-projects="${t.num_projects_raw != null ? t.num_projects_raw : ''}"
        data-budget="${t.budget_raw != null ? t.budget_raw : ''}"
        data-currency="${escapeHtml(t.currency)}"
        data-type="${escapeHtml(t.vote_type)}"
        data-aklabel="${escapeHtml(t.approval_k_label || '')}"
        data-aktype="${escapeHtml(t.approval_k_type || '')}"
        data-aknapsack="${t.approval_knapsack ? '1' : '0'}"
        data-cpts="${escapeHtml(t.cumulative_points_label || '')}"
        data-vlen="${t.vote_length_raw != null ? t.vote_length_raw.toFixed(3) : ''}"
        data-fully="${t.fully_funded ? '1' : '0'}"
        data-experimental="${t.experimental ? '1' : '0'}"
        data-quality="${t.quality.toFixed(6)}"
        data-geo="${t.has_geo ? '1' : '0'}"
        data-beneficiaries="${t.has_beneficiaries ? '1' : '0'}"
        data-category="${t.has_category ? '1' : '0'}"
        data-new="${t.is_new ? '1' : '0'}"
        data-checker-status="${escapeHtml(t.checker_status || '')}"
        data-checker-label="${escapeHtml(t.checker_short_label || '')}"
        data-checker-tooltip="${escapeHtml(t.checker_tooltip || '')}"
        data-checker-errors="${t.checker_error_count != null ? t.checker_error_count : 0}"
        data-checker-warnings="${t.checker_warning_count != null ? t.checker_warning_count : 0}"
        ${t.num_selected_projects_raw != null ? `data-selected="${t.num_selected_projects_raw}"` : ''}
        data-rule="${escapeHtml(t.rule_raw)}"
        data-edition="${escapeHtml(t.edition)}"
        data-language="${escapeHtml(t.language)}"
    `;

    return `
      <section class="tile" ${dataAttrs}>
        ${renderCheckerBadge(t)}
        <div class="tile-header">
          <input class="row-check" type="checkbox" data-file="${escapeHtml(t.file_name)}" ${isSelected ? 'checked' : ''} />
          <div class="title-row">
            <h2>${escapeHtml(t.title).replace(/_/g, ' ')}</h2>
            <span class="labels">
                ${t.experimental ? '<span class="tag exp" title="Dataset marked as experimental">Experimental</span>' : ''}
                ${t.fully_funded ? '<span class="tag funded" title="All selected projects are funded">Fully funded</span>' : ''}
                ${tags}
            </span>
          </div>
          <span class="qs" title="QS = (avg vote length)³ × (projects)² × (votes). Higher is better.">QS ${t.quality_short}</span>
          <div class="tile-actions">
            <a class="doc" href="/preview/${t.file_name}" title="Preview" data-track="file_preview" data-track-category="engagement"></a>
            <a class="visualization" href="/visualize/${t.file_name}" title="Visualize" data-track="file_visualize" data-track-category="engagement"></a>
            <a class="download" href="/download/${t.file_name}" title="Download" 
               data-track="file_download" data-track-category="download" 
               data-filename="${t.file_name}" data-download-type="single"></a>
          </div>
          </div>
        </div>
        <!-- Mobile: summary bar with votes/projects + expand toggle (hidden on desktop) -->
        <div class="tile-infobar">
          <div class="tile-infobar-stats">
            <span class="tis-item"><span class="tis-label"># votes</span><strong>${t.num_votes}</strong></span>
            <span class="tis-sep">·</span>
            <span class="tis-item"><span class="tis-label"># projects</span><strong>${t.num_projects}</strong></span>
          </div>
          <button class="tile-expand-btn" type="button"><span class="tile-expand-label">More</span><svg class="tile-expand-chevron" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><polyline points="6 9 12 15 18 9"/></svg></button>
        </div>
        <!-- Mobile: expanded panel with full stats + actions (hidden on desktop) -->
        <div class="tile-expandable">
          <div class="mobile-meta">
            ${t.description ? `<div class="mobile-meta-desc"><span>Description</span><p>${escapeHtml(t.description)}</p></div>` : ''}
            ${t.vote_type ? `<div><span>Vote type</span><strong>${escapeHtml(t.vote_type)}</strong></div>` : ''}
            ${t.budget ? `<div><span>Budget</span><strong>${escapeHtml(t.budget)}</strong></div>` : ''}
            <div><span>Vote length</span><strong>${t.vote_length}</strong></div>
            ${(t.comments && t.comments.length > 0) ? `
            <div class="mobile-meta-comment-cell">
              <button class="mobile-comments-toggle" type="button" onclick="event.stopPropagation();var u=this.closest('.mobile-meta').querySelector('.mobile-comments-list');u.classList.toggle('open');this.classList.toggle('active')">${t.comments.length} comment${t.comments.length !== 1 ? 's' : ''}</button>
            </div>
            <ul class="mobile-comments-list">
              ${t.comments.map(c => `<li><span>•</span><span>${escapeHtml(c)}</span></li>`).join('')}
            </ul>
            ` : ''}
          </div>
          <div class="tile-actions-mobile">
            <a class="doc" href="/preview/${t.file_name}" title="Preview"><span>Preview</span></a>
            <a class="visualization" href="/visualize/${t.file_name}" title="Visualize"><span>Charts</span></a>
            <a class="download" href="/download/${t.file_name}" title="Download"
               data-track="file_download" data-track-category="download"
               data-filename="${t.file_name}" data-download-type="single"><span>Download</span></a>
          </div>
        </div>
        <div class="grid head">
          <div>Description</div>
          <div>Votes</div>
          <div>Projects</div>
          <div>Budget${t.currency ? ' ' + escapeHtml(t.currency) : ''}</div>
          <div>Vote type</div>
          <div>Vote length</div>
        </div>
        <div class="grid">
          <div class="muted">${escapeHtml(t.description)}</div>
          <div>${t.num_votes}</div>
          <div>${t.num_projects}</div>
          <div>${budgetHtml}</div>
          <div>${voteTypeHtml}</div>
          <div>${t.vote_length}</div>
        </div>
        ${(t.comments && t.comments.length > 0) ? `
        <div style="padding: 0 16px 8px 16px;">
          <details class="mt-1 comments-block">
            <summary class="inline-flex items-center gap-1 text-[11px] px-2 py-0.5 rounded bg-slate-100 text-slate-700 border border-slate-200 cursor-pointer comments-toggle" onclick="event.stopPropagation()" title="Parsed from META 'comment' using #n: markers">${t.comments.length} comment${t.comments.length !== 1 ? 's' : ''}</summary>
            <ul class="mt-1.5 text-[11px] text-slate-700 space-y-0.5">
              ${t.comments.slice(0, 3).map(c => `<li class="flex items-start gap-1"><span class="text-slate-400">•</span><span>${escapeHtml(c)}</span></li>`).join('')}
            </ul>
            ${t.comments.length > 3 ? `
            <details class="mt-1">
              <summary class="text-[11px] text-indigo-600 cursor-pointer" onclick="event.stopPropagation()">Show ${t.comments.length - 3} more</summary>
              <ul class="mt-1 text-[11px] text-slate-700 space-y-1">
                ${t.comments.slice(3).map(c => `<li class="flex items-start gap-1"><span class="text-slate-400">•</span><span>${escapeHtml(c)}</span></li>`).join('')}
              </ul>
            </details>
            ` : ''}
          </details>
        </div>
        ` : ''}
      </section>
    `;
  }

  function updateURL(params) {
    if (updateURLTimeout) clearTimeout(updateURLTimeout);
    updateURLTimeout = setTimeout(() => {
      const cleanParams = new URLSearchParams();
      for (const [key, value] of params.entries()) {
        if (value === '' || value === null || value === undefined) continue;
        if (value === 'false') continue;
        if (key === 'order_by' && value === 'quality') continue;
        if (key === 'order_dir' && value === 'desc') continue;
        if (key === 'limit') continue;
        if (key === 'offset') continue;
        if (key === 'city') {
          cleanParams.set(key, toCityUrlValue(value));
        } else {
          cleanParams.set(key, value);
        }
      }
      const newURL = window.location.pathname + (cleanParams.toString() ? '?' + cleanParams.toString() : '');
      history.replaceState({}, '', newURL);
    }, 300);
  }

  function restoreFilters() {
    const params = new URLSearchParams(window.location.search);
    let hasFilters = false;

    const set = (el, paramName) => {
        if (!el) return;
        const val = params.get(paramName);
        if (val) {
            el.value = val;
            hasFilters = true;
        }
    };
    
    const setCheck = (el, paramName) => {
        if (!el) return;
        const val = params.get(paramName);
        if (val === 'true') {
            el.checked = true;
            hasFilters = true;
        }
    };

    set(filters.search, 'search');
    updateSearchClearButton();
    set(filters.country, 'country');
    if (filters.city) {
      const cityFromUrl = params.get('city');
      if (cityFromUrl) {
        filters.city.value = fromCityUrlValue(cityFromUrl);
        hasFilters = true;
      }
    }
    set(filters.year, 'year');
    set(filters.votesMin, 'votes_min');
    set(filters.votesMax, 'votes_max');
    set(filters.projectsMin, 'projects_min');
    set(filters.projectsMax, 'projects_max');
    set(filters.lenMin, 'len_min');
    set(filters.lenMax, 'len_max');
    set(filters.type, 'type');
    set(filters.rule, 'rule');
    
    setCheck(filters.excludeFully, 'exclude_fully');
    setCheck(filters.excludeExperimental, 'exclude_experimental');
    setCheck(filters.requireGeo, 'require_geo');
    setCheck(filters.requireBeneficiaries, 'require_beneficiaries');
    setCheck(filters.requireBeneficiaries, 'require_target');
    setCheck(filters.requireCategory, 'require_category');
    setCheck(filters.requireNew, 'require_new');
    
    set(filters.orderBy, 'order_by');
    
    const dir = params.get('order_dir');
    if (dir && filters.orderDir) {
        filters.orderDir.dataset.dir = dir;
        filters.orderDir.textContent = dir === 'asc' ? '↑' : '↓';
        if (dir !== 'desc') hasFilters = true;
    }
    
    return hasFilters;
  }

  function applyOptionCounts(selectEl, counts) {
    if (!selectEl) return;
    Array.from(selectEl.options).forEach(opt => {
      if (!opt.value) return;
      const baseLabel = opt.dataset.baseLabel || opt.value;
      const count = counts && Object.prototype.hasOwnProperty.call(counts, opt.value)
        ? counts[opt.value]
        : null;
      opt.textContent = count === null || count === undefined
        ? baseLabel
        : `${baseLabel} (${count})`;
    });
  }

  async function fetchOptions() {
    try {
        const res = await fetch('/api/options');
        const data = await res.json();
        
        combinations = data.combinations || [];
        cityToSlug = data.city_slug_map || {};
        slugToCity = {};
        Object.entries(cityToSlug).forEach(([city, slug]) => {
          if (slug) slugToCity[slug] = city;
        });
        
        if (filters.country) {
            data.countries.forEach(c => {
                const o = document.createElement('option');
                o.value = c;
                o.textContent = c;
                o.dataset.baseLabel = c;
                filters.country.appendChild(o);
            });
        }
        
        if (filters.city) {
            data.cities.forEach(c => {
                const o = document.createElement('option');
                o.value = c;
                o.textContent = c;
                o.dataset.baseLabel = c;
                filters.city.appendChild(o);
            });
        }
        
        if (filters.year) {
            data.years.forEach(y => {
                const o = document.createElement('option');
                o.value = y;
                o.textContent = y;
                o.dataset.baseLabel = y;
                filters.year.appendChild(o);
            });
        }

        if (filters.type) {
          Array.from(filters.type.options).forEach(opt => {
            if (!opt.value) return;
            if (!opt.dataset.baseLabel) opt.dataset.baseLabel = opt.textContent;
          });
        }

        if (filters.rule) {
            (data.rules || []).forEach(r => {
                const o = document.createElement('option');
                o.value = r;
                o.textContent = r;
                o.dataset.baseLabel = r;
                filters.rule.appendChild(o);
            });
        }

        optionCounts.country = data.available_country_counts || {};
        optionCounts.city = data.available_city_counts || {};
        optionCounts.year = data.available_year_counts || {};
        optionCounts.type = data.available_vote_type_counts || {};
        optionCounts.rule = data.available_rule_counts || {};
        applyOptionCounts(filters.country, optionCounts.country);
        applyOptionCounts(filters.city, optionCounts.city);
        applyOptionCounts(filters.year, optionCounts.year);
        applyOptionCounts(filters.type, optionCounts.type);
        applyOptionCounts(filters.rule, optionCounts.rule);
        initFilterPickers();
        
    } catch (e) {
        console.error("Failed to fetch options", e);
    }
  }

  async function fetchTiles(reset = false) {
    if (isLoading) return;
    if (reset) {
        currentOffset = 0;
        hasMore = true;
        $$('.tile').forEach(el => el.remove());
        
        // Clear selection on filter change
        selectedFiles.clear();
        excludedFiles.clear();
        isSelectAllActive = false;
        if (selectAll) {
          selectAll.checked = false;
          selectAll.indeterminate = false;
        }
        updateSelectionUI();
    }
    if (!hasMore) return;

    isLoading = true;
    if (container) container.classList.add('loading');

    const params = new URLSearchParams(getFilterValues());
    params.set('offset', currentOffset);
    params.set('limit', limit);

    try {
        const res = await fetch(`/api/search?${params.toString()}`);
        const data = await res.json();
        
        totalCount = data.total;
        if (countEl) countEl.textContent = totalCount;
        updateDrawerFooter();

        if (data.tiles.length < limit) {
            hasMore = false;
        }

        const html = data.tiles.map(renderTile).join('');
        if (sentinel) sentinel.insertAdjacentHTML('beforebegin', html);
        
        currentOffset += data.tiles.length;
        
        // Re-attach event listeners for new elements (checkboxes, etc)
        interceptDownloads();
        
        if (isSelectAllActive) {
            $$('.row-check').forEach(cb => {
            const file = cb.dataset.file;
            cb.checked = !excludedFiles.has(file);
            });
            updateSelectionUI();
        }
        
        updateURL(params);

    } catch (e) {
        console.error("Failed to fetch tiles", e);
    } finally {
        isLoading = false;
        if (container) container.classList.remove('loading');
    }
  }

  async function updateFilterAvailability() {
    const requestId = ++availabilityRequestId;
    try {
      const params = new URLSearchParams(getFilterValues());
      params.delete('order_by');
      params.delete('order_dir');

      const res = await fetch(`/api/options?${params.toString()}`);
      const data = await res.json();
      if (requestId !== availabilityRequestId) return;

      const availableCountries = new Set(data.available_countries || []);
      const availableCities = new Set(data.available_cities || []);
      const availableYears = new Set(data.available_years || []);
      const availableVoteTypes = new Set(data.available_vote_types || []);
      const availableRules = new Set(data.available_rules || []);

      if (filters.country) {
        Array.from(filters.country.options).forEach(opt => {
          if (!opt.value) return;
          const exists = availableCountries.has(opt.value);
          opt.disabled = !exists;
          opt.style.color = exists ? '' : '#ccc';
        });
        optionCounts.country = data.available_country_counts || {};
        applyOptionCounts(filters.country, optionCounts.country);
        renderPicker('country');
      }

      if (filters.city) {
        Array.from(filters.city.options).forEach(opt => {
          if (!opt.value) return;
          const exists = availableCities.has(opt.value);
          opt.disabled = !exists;
          opt.style.color = exists ? '' : '#ccc';
        });
        optionCounts.city = data.available_city_counts || {};
        applyOptionCounts(filters.city, optionCounts.city);
        renderPicker('city');
      }

      if (filters.year) {
        Array.from(filters.year.options).forEach(opt => {
          if (!opt.value) return;
          const exists = availableYears.has(opt.value);
          opt.disabled = !exists;
          opt.style.color = exists ? '' : '#ccc';
        });
        optionCounts.year = data.available_year_counts || {};
        applyOptionCounts(filters.year, optionCounts.year);
        renderPicker('year');
      }

      if (filters.type) {
        Array.from(filters.type.options).forEach(opt => {
          if (!opt.value) return;
          if (!opt.dataset.baseLabel) opt.dataset.baseLabel = opt.textContent;
          const exists = availableVoteTypes.has(opt.value);
          opt.disabled = !exists;
          opt.style.color = exists ? '' : '#ccc';
        });
        optionCounts.type = data.available_vote_type_counts || {};
        applyOptionCounts(filters.type, optionCounts.type);
        renderPicker('type');
      }

      if (filters.rule) {
        Array.from(filters.rule.options).forEach(opt => {
          if (!opt.value) return;
          const exists = availableRules.has(opt.value);
          opt.disabled = !exists;
          opt.style.color = exists ? '' : '#ccc';
        });
        optionCounts.rule = data.available_rule_counts || {};
        applyOptionCounts(filters.rule, optionCounts.rule);
        renderPicker('rule');
      }
    } catch (e) {
      console.error("Failed to update filter availability", e);
    }
  }

  function updateFilters() {
    updateFilterAvailability();
    updateFilterBadge();
    updateSearchClearButton();
    fetchTiles(true);
  }

  // Event Listeners
  Object.values(filters).forEach(el => {
    if (!el) return;
    if (el.tagName === 'SELECT' || el.type === 'checkbox') {
        el.addEventListener('change', updateFilters);
    } else {
        // Debounce text inputs
        let timeout;
        el.addEventListener('input', () => {
            clearTimeout(timeout);
            const inputMode = (el.getAttribute('inputmode') || '').toLowerCase();
            const delay = (inputMode === 'numeric' || inputMode === 'decimal') ? 700 : 500;
            timeout = setTimeout(updateFilters, delay);
        });
    }
  });

  if (filters.orderDir) {
      filters.orderDir.addEventListener('click', () => {
          const current = filters.orderDir.dataset.dir || 'desc';
          const next = current === 'desc' ? 'asc' : 'desc';
          filters.orderDir.dataset.dir = next;
          filters.orderDir.textContent = next === 'desc' ? '↓' : '↑'; // Or whatever icon
          updateFilters();
      });
  }

  if (searchClearBtn && filters.search) {
      searchClearBtn.addEventListener('click', () => {
          filters.search.value = '';
          updateSearchClearButton();
          updateFilters();
          filters.search.focus();
      });
  }

  if (document.getElementById('filtersClear')) {
      document.getElementById('filtersClear').addEventListener('click', () => {
          // Reset all filters
          if (filters.search) filters.search.value = '';
          updateSearchClearButton();
          if (filters.country) filters.country.value = '';
          // ... reset others ...
          // For brevity, just reload page or reset manually
          window.location.href = '/';
      });
  }

  // Infinite Scroll
  if (sentinel) {
      const observer = new IntersectionObserver((entries) => {
          if (entries[0].isIntersecting && hasMore && !isLoading) {
              fetchTiles(false);
          }
      });
      observer.observe(sentinel);
  }

  // Selection Logic
  if (container) {
      container.addEventListener('click', (e) => {
          // Expand button for mobile
          const expandBtn = e.target.closest('.tile-expand-btn');
          if (expandBtn) {
              const parentTile = expandBtn.closest('.tile');
              if (parentTile) {
                  parentTile.classList.toggle('expanded');
                  const label = expandBtn.querySelector('.tile-expand-label');
                  if (label) label.textContent = parentTile.classList.contains('expanded') ? 'Less' : 'More';
              }
              return;
          }

          // Handle tile click for selection (ignoring interactive elements)
          const tile = e.target.closest('.tile');
          if (tile) {
              // Ignore clicks on links, buttons, inputs, details/summary
              if (e.target.closest('a') || 
                  e.target.closest('button') || 
                  e.target.closest('input') || 
                  e.target.closest('summary') ||
                  e.target.closest('details')) {
                  return;
              }
              
              const checkbox = tile.querySelector('.row-check');
              if (checkbox) {
                  checkbox.checked = !checkbox.checked;
                  const file = checkbox.dataset.file;
                  if (isSelectAllActive) {
                    if (checkbox.checked) excludedFiles.delete(file);
                    else excludedFiles.add(file);
                  } else {
                    if (checkbox.checked) selectedFiles.add(file);
                    else selectedFiles.delete(file);
                  }
                  updateSelectionUI();
              }
          }
      });

      container.addEventListener('change', (e) => {
          if (e.target.classList.contains('row-check')) {
              const file = e.target.dataset.file;
            if (isSelectAllActive) {
              if (e.target.checked) excludedFiles.delete(file);
              else excludedFiles.add(file);
              } else {
              if (e.target.checked) selectedFiles.add(file);
              else selectedFiles.delete(file);
              }
              updateSelectionUI();
          }
      });
  }

  if (selectAll) {
      selectAll.addEventListener('change', (e) => {
          const checked = e.target.checked;
          isSelectAllActive = checked;
        excludedFiles.clear();
        if (checked) selectedFiles.clear();
          $$('.row-check').forEach(cb => {
              cb.checked = checked;
              if (!checked) {
                selectedFiles.delete(cb.dataset.file);
              }
          });
          updateSelectionUI();
      });
  }

  function updateSelectionUI() {
      const count = isSelectAllActive
        ? Math.max(0, totalCount - excludedFiles.size)
        : selectedFiles.size;
      const isGlobal = isSelectAllActive;

      if (downloadBtn) {
        downloadBtn.textContent = count > 0 ? `Download ${count} selected file${count === 1 ? '' : 's'}` : 'Download selected';
        downloadBtn.disabled = count === 0;
      }

      if (selectAll) {
        selectAll.checked = isGlobal;
        selectAll.indeterminate = isGlobal && excludedFiles.size > 0;
      }
      
      // Sync hidden inputs for form submission
      // Remove existing hidden inputs
      $$('input[type="hidden"][name="files"]').forEach(el => el.remove());
      $$('input[type="hidden"][name="exclude"]').forEach(el => el.remove());
      $$('input[type="hidden"][name="select_all"]').forEach(el => el.remove());
      
      // Add new hidden inputs for selected files
      const form = document.getElementById('downloadForm');
      if (form) {
        if (isGlobal) {
          const allInput = document.createElement('input');
          allInput.type = 'hidden';
          allInput.name = 'select_all';
          allInput.value = 'true';
          form.appendChild(allInput);

          excludedFiles.forEach(file => {
            const input = document.createElement('input');
            input.type = 'hidden';
            input.name = 'exclude';
            input.value = file;
            form.appendChild(input);
          });
        } else {
              selectedFiles.forEach(file => {
                  const input = document.createElement('input');
                  input.type = 'hidden';
                  input.name = 'files';
                  input.value = file;
                  form.appendChild(input);
              });
          }
      }
  }

  // Initial load handling
  // If tiles are already present (from server), set offset
  const initialTiles = $$('.tile');
  if (initialTiles.length > 0) {
      currentOffset = initialTiles.length;
      // Also populate selectedFiles from checked boxes
      $$('.row-check:checked').forEach(cb => selectedFiles.add(cb.dataset.file));
      updateSelectionUI();
  } else {
      // If no tiles, fetch first batch
      fetchTiles(false);
  }

  // Fit the desktop panel below its actual top edge, including the newsletter.
  // Only the filter body scrolls; the clear action stays inside the viewport.
  if (filtersPanel) {
    let panelResizeFrame = null;
    const updatePanelHeight = () => {
      panelResizeFrame = null;
      if (window.innerWidth <= 768) {
        filtersPanel.style.removeProperty('--filters-available-height');
        return;
      }
      const stickyTop = parseFloat(getComputedStyle(filtersPanel).top) || 0;
      const top = Math.max(stickyTop, filtersPanel.getBoundingClientRect().top);
      const height = Math.max(0, document.documentElement.clientHeight - top - 12);
      filtersPanel.style.setProperty('--filters-available-height', `${height}px`);
    };
    const schedulePanelResize = () => {
      if (panelResizeFrame === null) {
        panelResizeFrame = requestAnimationFrame(updatePanelHeight);
      }
    };
    window.addEventListener('resize', schedulePanelResize);
    window.addEventListener('scroll', schedulePanelResize, { passive: true });
    if (typeof ResizeObserver !== 'undefined') {
      const observer = new ResizeObserver(schedulePanelResize);
      [document.getElementById('mainNav'), document.getElementById('newsletterBanner')]
        .filter(Boolean).forEach(el => observer.observe(el));
    }
    schedulePanelResize();
    filtersPanel.setAttribute('aria-hidden', String(window.innerWidth <= 768));
  }

  // Mobile Drawer
  const drawerShowBtn = document.getElementById('drawerShowResults');
  const drawerClearBtn = document.getElementById('drawerClearAll');
  if (drawerShowBtn) drawerShowBtn.addEventListener('click', closeDrawer);
  if (drawerClearBtn) drawerClearBtn.addEventListener('click', () => { window.location.href = '/'; });

  function ensureBackdrop(){
    if (filtersBackdrop) return filtersBackdrop;
    filtersBackdrop = document.createElement('div');
    filtersBackdrop.className = 'filters-backdrop';
    document.body.appendChild(filtersBackdrop);
    filtersBackdrop.addEventListener('click', closeDrawer);
    return filtersBackdrop;
  }
  function openDrawer(){
    if(!filtersPanel) return;
    ensureBackdrop().classList.add('show');
    filtersPanel.classList.add('drawer-open');
    filtersPanel.setAttribute('aria-hidden','false');
    document.documentElement.style.overflow = 'hidden';
    document.body.style.overflow = 'hidden';
    if(openFiltersBtn) openFiltersBtn.setAttribute('aria-expanded','true');
  }
  function closeDrawer(){
    if(!filtersPanel) return;
    if(filtersBackdrop) filtersBackdrop.classList.remove('show');
    filtersPanel.classList.remove('drawer-open');
    filtersPanel.setAttribute('aria-hidden', String(window.innerWidth <= 768));
    document.documentElement.style.overflow = '';
    document.body.style.overflow = '';
    if(openFiltersBtn) openFiltersBtn.setAttribute('aria-expanded','false');
  }
  if(openFiltersBtn && filtersPanel){
    openFiltersBtn.addEventListener('click', (e)=>{
      e.preventDefault();
      if(filtersPanel.classList.contains('drawer-open')) closeDrawer(); else openDrawer();
    });
    if(closeFiltersBtn){ closeFiltersBtn.addEventListener('click', closeDrawer); }
    document.addEventListener('keydown', (e)=>{
      if(e.key === 'Escape') closeDrawer();
    });
    window.addEventListener('resize', ()=>{
      if(window.innerWidth > 768) closeDrawer();
      else if(!filtersPanel.classList.contains('drawer-open')) filtersPanel.setAttribute('aria-hidden','true');
    });
  }

  // Snapshot & Download Logic
  function showSnapshotNotification(snapshotId, snapshotUrl) {
    // Create notification element
    const notification = document.createElement('div');
    notification.className = 'snapshot-notification';
    notification.innerHTML = `
      <div class="snapshot-content">
        <h4>Download Saved!</h4>
        <p>Your download has been saved with a permanent link:</p>
        <div class="snapshot-link-container">
          <input type="text" readonly value="${snapshotUrl}" class="snapshot-link" id="snapshot-link-${snapshotId}">
          <button type="button" class="copy-btn" data-target="snapshot-link-${snapshotId}">Copy</button>
        </div>
        <small>This link will always point to the exact same files, even if they're updated later.</small>
        <button type="button" class="close-btn" onclick="this.parentElement.parentElement.remove()">×</button>
      </div>
    `;
    
    // Add to page
    document.body.appendChild(notification);
    
    // Add copy functionality
    notification.querySelector('.copy-btn').addEventListener('click', function() {
      const input = notification.querySelector('.snapshot-link');
      navigator.clipboard.writeText(input.value).catch(() => {
        // fallback for older browsers
        input.select();
        document.execCommand('copy');
      });

      // Show feedback
      this.textContent = 'Copied!';
      setTimeout(() => {
        this.textContent = 'Copy';
      }, 2000);
    });
    
    // Auto-remove after 30 seconds
    setTimeout(() => {
      if (notification.parentElement) {
        notification.remove();
      }
    }, 30000);
  }
  
  function handleSnapshotInfo(response) {
    const snapshotId = response.headers.get('X-Download-Snapshot-ID');
    const snapshotUrl = response.headers.get('X-Download-Snapshot-URL');
    
    if (snapshotId && snapshotUrl) {
      showSnapshotNotification(snapshotId, snapshotUrl);
    }
  }

  function showLargeSelectionChoiceModal(selectedCount) {
    return new Promise((resolve) => {
      const overlay = document.createElement('div');
      overlay.className = 'download-choice-overlay';
      overlay.setAttribute('role', 'presentation');

      const modal = document.createElement('div');
      modal.className = 'download-choice-modal';
      modal.setAttribute('role', 'dialog');
      modal.setAttribute('aria-modal', 'true');
      modal.setAttribute('aria-labelledby', 'download-choice-title');

      modal.innerHTML = `
        <div class="download-choice-header">
          <h3 id="download-choice-title">Large download selected</h3>
          <button type="button" class="download-choice-close" data-choice="cancel" aria-label="Cancel download">×</button>
        </div>
        <p class="download-choice-lead">
          You selected <strong>${selectedCount}</strong> files. Preparing a ZIP with only these files may take a while.
        </p>
        <p>
          Downloading the full archive is usually faster because it is already prepared on the server.
        </p>
        <div class="download-choice-actions">
          <button type="button" class="download-choice-btn primary" data-choice="all">Download all (faster)</button>
          <button type="button" class="download-choice-btn secondary" data-choice="selected">Keep downloading only selected (${selectedCount})</button>
        </div>
      `;

      overlay.appendChild(modal);
      document.body.appendChild(overlay);

      const prevOverflow = document.body.style.overflow;
      document.body.style.overflow = 'hidden';

      const buttons = Array.from(modal.querySelectorAll('.download-choice-btn'));
      const allBtn = modal.querySelector('[data-choice="all"]');
      const cancelBtn = modal.querySelector('[data-choice="cancel"]');

      function cleanup(choice) {
        document.removeEventListener('keydown', onKeyDown);
        overlay.removeEventListener('click', onOverlayClick);
        buttons.forEach((btn) => btn.removeEventListener('click', onBtnClick));
        document.body.style.overflow = prevOverflow;
        overlay.remove();
        resolve(choice);
      }

      function onBtnClick(e) {
        const choice = e.currentTarget.getAttribute('data-choice');
        cleanup(choice || 'cancel');
      }

      function onOverlayClick(e) {
        if (e.target === overlay) cleanup('cancel');
      }

      function onKeyDown(e) {
        if (e.key === 'Escape') {
          e.preventDefault();
          cleanup('cancel');
          return;
        }

        if (e.key === 'Tab') {
          const focusable = buttons;
          if (!focusable.length) return;
          const first = focusable[0];
          const last = focusable[focusable.length - 1];
          if (e.shiftKey && document.activeElement === first) {
            e.preventDefault();
            last.focus();
          } else if (!e.shiftKey && document.activeElement === last) {
            e.preventDefault();
            first.focus();
          }
        }
      }

      buttons.forEach((btn) => btn.addEventListener('click', onBtnClick));
      overlay.addEventListener('click', onOverlayClick);
      document.addEventListener('keydown', onKeyDown);

      // Default action requested by product decision.
      if (allBtn) allBtn.focus();
      if (!allBtn && cancelBtn) cancelBtn.focus();
    });
  }
  
  function parseContentDispositionFilename(cd) {
    if (!cd) return null;
    try {
      // filename* (RFC 5987)
      const mStar = cd.match(/filename\*=([^;]+)/i);
      if (mStar && mStar[1]) {
        const v = mStar[1].trim();
        const parts = v.split("''");
        const rest = parts.length > 1 ? parts.slice(1).join("''") : v;
        try { return decodeURIComponent(rest); } catch(_) { return rest; }
      }
      // filename="..."
      const mQuoted = cd.match(/filename="([^"]+)"/i);
      if (mQuoted && mQuoted[1]) return mQuoted[1];
      // filename=...
      const mPlain = cd.match(/filename=([^;]+)/i);
      if (mPlain && mPlain[1]) return mPlain[1].trim();
    } catch(_){}
    return null;
  }

  function interceptDownloads() {
    // Intercept single file downloads
    $$('a.download').forEach(link => {
      if (link.href.includes('/download/snapshot/')) return; // Skip snapshot links
      if (link.dataset.intercepted) return; // Skip already intercepted
      link.dataset.intercepted = 'true';
      
      link.addEventListener('click', async function(e) {
        e.preventDefault();
        const isSingle = this.dataset && this.dataset.downloadType === 'single';
        const hrefUrl = this.href;

        function filenameFromUrl(u){
          try{
            const url = new URL(u, window.location.origin);
            const path = url.pathname;
            const base = path.substring(path.lastIndexOf('/')+1);
            return decodeURIComponent(base || 'download');
          }catch(_) { return 'download'; }
        }

        try {
          const response = await fetch(this.href);
          const blob = await response.blob();
          
          // Check for snapshot headers (skip for single-file direct downloads)
          if (!isSingle) {
            handleSnapshotInfo(response);
          }
          
          // Trigger download
          const url = window.URL.createObjectURL(blob);
          const a = document.createElement('a');
          a.href = url;
          const cd = response.headers.get('Content-Disposition') || '';
          const cdName = parseContentDispositionFilename(cd);
          a.download = cdName || filenameFromUrl(hrefUrl);
          document.body.appendChild(a);
          a.click();
          document.body.removeChild(a);
          window.URL.revokeObjectURL(url);
          
        } catch (error) {
          console.error('Download failed:', error);
          // Fallback to normal download
          window.location.href = this.href;
        }
      });
    });
  }
  
  // Mini Popover Logic
  let mini = null, hideMiniT = null;
  function getMini(){
    if(mini) return mini;
    mini = document.createElement('div');
    mini.className = 'mini-pop';
    mini.innerHTML = '<div class="mini-head"></div><div class="mini-sub"></div><div class="mini-grid"></div><div class="mini-actions"><a target="_blank" rel="noopener">Open full preview →</a></div>';
    document.body.appendChild(mini);
    mini.addEventListener('mouseenter', ()=>{ if(hideMiniT){ clearTimeout(hideMiniT); hideMiniT=null; } });
    mini.addEventListener('mouseleave', ()=> scheduleMiniHide());
    return mini;
  }
  function scheduleMiniHide(){ if(hideMiniT){ clearTimeout(hideMiniT); } hideMiniT = setTimeout(()=>{ if(mini) mini.classList.remove('show'); }, 80); }
  function positionMini(anchor){
    const r = anchor.getBoundingClientRect();
    const top = Math.max(8, r.bottom + 8);
    
    // Responsive width for mini popup
    const isMobile = window.innerWidth <= 768;
    const popupWidth = isMobile ? Math.min(320, window.innerWidth - 32) : 360;
    const left = Math.min(window.innerWidth - 16 - popupWidth, Math.max(8, r.right - popupWidth));
    
    // mini is position: fixed -> use viewport coordinates, no scroll offsets
    mini.style.top = `${top}px`;
    mini.style.left = `${left}px`;
    mini.style.maxWidth = `${popupWidth}px`;
  }
  function fillMini(tile, href){
    const head = mini.querySelector('.mini-head');
    const sub = mini.querySelector('.mini-sub');
    const grid = mini.querySelector('.mini-grid');
    const link = mini.querySelector('.mini-actions a');
    // Hide title/sub; present key details in the info grid instead
    head.textContent = '';
    head.style.display = 'none';
    sub.textContent = '';
    sub.style.display = 'none';
    grid.innerHTML = '';
    const toTitle = (s)=>String(s||'').toLowerCase().replace(/\b\w/g, c=>c.toUpperCase());
    function row(k,v){ const dk=document.createElement('div'); dk.className='k'; dk.textContent=k; const dv=document.createElement('div'); dv.className='v'; dv.textContent=v; grid.appendChild(dk); grid.appendChild(dv); }
    function rowHtml(k,vHtml){ const dk=document.createElement('div'); dk.className='k'; dk.textContent=k; const dv=document.createElement('div'); dv.className='v'; dv.innerHTML=vHtml; grid.appendChild(dk); grid.appendChild(dv); }
    // Primary details first: Country / Unit / Year (of voting) with bold values
    if(tile.dataset.country) rowHtml('Country', `<strong>${escapeHtml(toTitle(tile.dataset.country))}</strong>`);
    if(tile.dataset.city) rowHtml('Unit', `<strong>${escapeHtml(tile.dataset.city)}</strong>`);
    if(tile.dataset.year) rowHtml('Year (of voting)', `<strong>${escapeHtml(tile.dataset.year)}</strong>`);
    // Show items that are NOT already shown in the tile grid itself
  if(tile.dataset.checkerStatus && tile.dataset.checkerStatus !== 'not_checked'){
    row('Checker status', tile.dataset.checkerLabel || tile.dataset.checkerStatus);
  }
  if(tile.dataset.rule) row('Rule', tile.dataset.rule);
  if(tile.dataset.edition) row('Edition', tile.dataset.edition);
  if(tile.dataset.language) row('Language', tile.dataset.language);
  if(tile.dataset.selected && tile.dataset.selected !== '0') row('# selected projects', tile.dataset.selected);
    if(tile.dataset.fully === '1') row('Funding status', 'Fully funded');
    if(tile.dataset.experimental === '1') row('Flag', 'Experimental');
    // Keep a short description only if tile's description is empty (fallback)
    if(!tile.dataset.desc && tile.dataset.webpage) row('Webpage', tile.dataset.webpage);
    link.href = href;
  }
  // Use mouseover/mouseout for reliable delegation
  document.addEventListener('mouseover', (e)=>{
    if (window.innerWidth <= 768) return;
    const a = e.target && e.target.closest && e.target.closest('a.doc');
    if(!a) return;
    const tile = a.closest('.tile');
    if(!tile) return;
    const href = a.href || `/preview/${encodeURIComponent(tile.dataset.file || '')}`;
    getMini();
    fillMini(tile, href);
    positionMini(a);
    mini.classList.add('show');
    
    // Track dataset hover
    if (window.pabulibTrack && tile.dataset.file) {
      window.hoverStartTime = Date.now();
      window.pabulibTrack.datasetHover(tile.dataset.file);
    }
  }, true);
  document.addEventListener('mouseout', (e)=>{
    const a = e.target && e.target.closest && e.target.closest('a.doc');
    if(!a) return;
    // If moving into the mini popover itself, keep it shown
    const toEl = e.relatedTarget;
    if(toEl && mini && (toEl === mini || (toEl.closest && toEl.closest('.mini-pop')))) return;
    scheduleMiniHide();
  }, true);
  window.addEventListener('scroll', ()=>{ if(mini) mini.classList.remove('show'); }, {passive:true});

  document.addEventListener('mouseover', (e) => {
    const badge = e.target && e.target.closest && e.target.closest('.checker-ribbon');
    if (!badge) return;
    showCheckerTip(badge);
  }, true);
  document.addEventListener('mouseout', (e) => {
    const badge = e.target && e.target.closest && e.target.closest('.checker-ribbon');
    if (!badge) return;
    const toEl = e.relatedTarget;
    if (toEl && checkerTip && (toEl === checkerTip || (toEl.closest && toEl.closest('.checker-tip')))) return;
    scheduleCheckerTipHide();
  }, true);
  window.addEventListener('scroll', ()=>{ if(checkerTip) checkerTip.classList.remove('show'); }, {passive:true});

  // Download Form Handler (Progress Bar & Polling)
  const downloadForm = document.getElementById('downloadForm');
  if (downloadForm) {
      downloadForm.addEventListener('submit', async (e) => {
          e.preventDefault();
          
        const selectedCount = isSelectAllActive
          ? Math.max(0, totalCount - excludedFiles.size)
          : selectedFiles.size;
        if (selectedCount === 0) return;

          const willBuildLargeZip = selectedCount >= LARGE_SELECTION_HINT_THRESHOLD && (
            !isSelectAllActive || excludedFiles.size > 0 || isAnyFilterActive()
          );

          let forceDownloadAll = false;
          if (willBuildLargeZip) {
            const choice = await showLargeSelectionChoiceModal(selectedCount);
            if (choice === 'cancel') return;
            forceDownloadAll = choice === 'all';
          }

          // Build form data
          const fd = new FormData(downloadForm);
          
          // Check if we should use "select_all" optimization
          if (isSelectAllActive || forceDownloadAll) {
             fd.append('select_all', 'true');
             // Select-all mode sends selection intent without enumerating every file.
             fd.delete('files');
             
             // Preserve current filter-aware select-all behavior, unless user explicitly
             // chose the faster "download all files" option above.
             if (!forceDownloadAll) {
               const filters = getFilterValues();
               for (const [key, value] of Object.entries(filters)) {
                   if (value !== '' && value !== null && value !== undefined && value !== false) {
                       fd.append(key, value);
                   }
               }
             } else {
               // Ensure we request an unfiltered full archive.
               fd.delete('exclude');
               ['search','country','city','year','votes_min','votes_max','projects_min','projects_max','len_min','len_max','type','rule','exclude_fully','exclude_experimental','require_geo','require_beneficiaries','require_target','require_category','require_new'].forEach((k) => fd.delete(k));
             }
          }

          // Show progress UI
          const box = document.getElementById('downloadProgress');
          const bar = document.getElementById('dlBar');
          const phase = document.getElementById('dlPhase');
          const text = document.getElementById('dlText');
          const pct = document.getElementById('dlPercent');
          const fileCount = document.getElementById('dlFileCount');
          const curSpan = document.getElementById('dlCurrent');
          const totSpan = document.getElementById('dlTotal');
          const nameSpan = document.getElementById('dlFileName');
          const hint = document.getElementById('dlHint');
          
          if(box){
            box.classList.remove('hidden');
            try { box.scrollIntoView({ behavior: 'smooth', block: 'center' }); } catch(_){}
            if(bar) bar.style.width = '0%';
            if(pct) pct.textContent = '0%';
            if(text) text.textContent = 'Preparing download...';
            if(phase){ phase.textContent = 'Preparing'; phase.className = 'px-2 py-1 rounded-full text-xs font-medium bg-indigo-100 text-indigo-700'; }
            if(fileCount) fileCount.classList.add('hidden');
            if(nameSpan) nameSpan.classList.add('hidden');
            if(hint) hint.textContent = 'We are zipping your selection on the server. This can take a moment.';
          }

          // Start job
          let startResp;
          try {
            let url = '/download-selected/start';
            if (fd.get('select_all') === 'true') {
                url += (url.includes('?') ? '&' : '?') + 'select_all=true';
            }
            startResp = await fetch(url, { method: 'POST', body: fd });
          } catch(err) {
            if(box) box.classList.add('hidden');
            alert('Failed to start download');
            return;
          }

          if(!startResp.ok){
            if(box) box.classList.add('hidden');
            try { const data = await startResp.json(); alert(data && data.error ? data.error : 'Failed to start download'); } catch(_){ alert('Failed to start download'); }
            return;
          }

          const startData = await startResp.json();
          const token = startData.token;
          const progUrl = startData.progress_url || `/download-selected/progress/${token}`;
          
          // Poll progress
          let tries = 0;
          const maxTries = 600; // 10 minutes
          
          while(tries < maxTries){
            tries++;
            let prog;
            try{
              const r = await fetch(progUrl, { cache: 'no-store' });
              if(!r.ok){ await new Promise(res=>setTimeout(res, 1000)); continue; }
              prog = await r.json();
            }catch(_){ await new Promise(res=>setTimeout(res, 1000)); continue; }
            
            if(!prog || !prog.ok){ await new Promise(res=>setTimeout(res, 800)); continue; }
            
            const d = prog;
            const total = Number(d.total||0);
            const current = Number(d.current||0);
            const percent = Number(d.percent||0);
            const currentName = d.current_name || '';
            
            if(bar) bar.style.width = Math.max(0, Math.min(100, percent)) + '%';
            if(pct) pct.textContent = Math.max(0, Math.min(100, percent)) + '%';
            
            if(phase){ 
                phase.textContent = (d.status === 'ready') ? 'Ready' : 'Zipping'; 
                phase.className = (d.status === 'ready') ? 'px-2 py-1 rounded-full text-xs font-medium bg-emerald-100 text-emerald-700' : 'px-2 py-1 rounded-full text-xs font-medium bg-indigo-100 text-indigo-700'; 
            }
            if(text) text.textContent = (d.status === 'ready') ? 'Download ready' : 'Zipping files...';
            
            if(fileCount){
              if(total>0){ fileCount.classList.remove('hidden'); } else { fileCount.classList.add('hidden'); }
              if(totSpan) totSpan.textContent = String(total);
              if(curSpan) curSpan.textContent = String(current);
            }
            
            if(nameSpan){
              if(currentName){
                nameSpan.classList.remove('hidden');
                nameSpan.textContent = currentName;
                nameSpan.title = currentName;
              } else {
                nameSpan.classList.add('hidden');
              }
            }
            
            if(d.error){
              if(box) box.classList.add('hidden');
              alert('Error while preparing download: ' + d.error);
              return;
            }
            
            if(d.done){
              // Trigger file download
              try{
                 const dlUrl = startData.file_url || `/download-selected/file/${token}`;
                 // Avoid buffering the whole ZIP in JS memory. Let the browser stream
                 // the download directly, which starts much faster for large archives.
                 try {
                   const headResp = await fetch(dlUrl, { method: 'HEAD' });
                   if (headResp.ok) {
                     handleSnapshotInfo(headResp);
                   }
                 } catch(_e) { /* non-fatal */ }
                 window.location.href = dlUrl;
              } catch(e) {
                  console.error(e);
                  window.location.href = startData.file_url || `/download-selected/file/${token}`;
              }
              
              setTimeout(() => {
                  if(box) box.classList.add('hidden');
              }, 3000);
              
              return;
            }
            
            await new Promise(res=>setTimeout(res, 500));
          }
          
          alert('Download timed out');
          if(box) box.classList.add('hidden');
      });
  }

  // Initialize
  if (typeof window !== 'undefined') {
    document.addEventListener('DOMContentLoaded', async () => {
        interceptDownloads();
        await fetchOptions();
        if (restoreFilters()) {
            renderAllPickers();
            fetchTiles(true);
        } else {
            renderAllPickers();
        }
        updateFilterAvailability();
        updateFilterBadge();
        updateSearchClearButton();
        updateDrawerFooter();

        // Collapse info-panel to icon-only when scrolled down
        const infoPanel = document.querySelector('.info-panel');
        if(infoPanel){
          const onInfoScroll = () => {
            infoPanel.classList.toggle('collapsed', window.scrollY > 80);
          };
          window.addEventListener('scroll', onInfoScroll, {passive:true});
          onInfoScroll();
        }

        // Mobile info chips toggle
        const chips = document.querySelectorAll('.tb-chip');
        const panels = document.querySelectorAll('.tb-tip-panel');
        chips.forEach(chip => {
            chip.addEventListener('click', () => {
                const targetId = chip.dataset.tip;
                const panel = document.getElementById(targetId);
                const isOpen = panel.classList.contains('open');
                panels.forEach(p => p.classList.remove('open'));
                chips.forEach(c => c.classList.remove('active'));
                if (!isOpen) {
                    panel.classList.add('open');
                    chip.classList.add('active');
                }
            });
        });
        panels.forEach(panel => {
            const closeBtn = panel.querySelector('.tb-tip-close');
            if (closeBtn) closeBtn.addEventListener('click', () => {
                panel.classList.remove('open');
                chips.forEach(c => c.classList.remove('active'));
            });
        });
    });
    // Re-run when new content is loaded dynamically
    document.addEventListener('contentLoaded', interceptDownloads);
  }

})();
