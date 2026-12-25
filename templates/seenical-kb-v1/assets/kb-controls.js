(function () {
    'use strict';

    const root = document.documentElement;
    const storageKey = 'seenical-kb-theme';
    const systemDark = window.matchMedia('(prefers-color-scheme: dark)');
    const modeIcons = {system: 'desktop', light: 'sun-o', dark: 'moon-o'};

    function savedMode() {
        try {
            const value = localStorage.getItem(storageKey);
            if (value === 'light' || value === 'dark') return value;
        } catch (_) {
            // The current page still supports the controls when storage is unavailable.
        }
        return 'system';
    }

    function updateAppearanceControls() {
        const trigger = document.querySelector('.kb-theme .kb-trigger');
        if (!trigger) return;
        // GitBook restores its cached color and font classes together during startup.
        // Keep the reader's font preferences and let the new control own the colors.
        trigger.closest('.book').classList.remove('color-theme-1', 'color-theme-2');
        const mode = root.dataset.kbMode;
        const selected = document.querySelector('.kb-option[data-kb-mode="' + mode + '"]');
        const label = trigger.dataset.label + ' · ' + selected.textContent.trim();
        trigger.setAttribute('aria-label', label);
        trigger.title = label;
        trigger.querySelector('.kb-theme-icon').className = 'fa fa-' + modeIcons[mode] + ' kb-theme-icon';
        document.querySelectorAll('.kb-option[data-kb-mode]').forEach(function (button) {
            button.setAttribute('aria-pressed', String(button.dataset.kbMode === mode));
        });
    }

    function applyAppearance(mode) {
        root.dataset.kbMode = mode;
        root.dataset.kbTheme = mode === 'system' ? (systemDark.matches ? 'dark' : 'light') : mode;
        updateAppearanceControls();
    }

    function followSystem() {
        if (root.dataset.kbMode === 'system') applyAppearance('system');
    }

    applyAppearance(savedMode());
    if (systemDark.addEventListener) systemDark.addEventListener('change', followSystem);
    else systemDark.addListener(followSystem);

    window.addEventListener('storage', function (event) {
        if (event.key === storageKey || event.key === null) applyAppearance(savedMode());
    });
    document.addEventListener('DOMContentLoaded', updateAppearanceControls);
    // GitBook can replace the book element during same-language navigation.
    (window.gitbook = window.gitbook || []).push(function () {
        window.gitbook.events.bind('page.change', updateAppearanceControls);
    });

    function closeMenusOutside(target) {
        document.querySelectorAll('.kb-tools details[open]').forEach(function (menu) {
            if (!menu.contains(target)) menu.open = false;
        });
    }

    document.addEventListener('focusin', function (event) {
        closeMenusOutside(event.target);
    });
    document.addEventListener('keydown', function (event) {
        if (event.key !== 'Escape') return;
        const menu = event.target.closest('.kb-tools details[open]');
        if (menu) {
            menu.open = false;
            menu.querySelector('summary').focus();
        }
    });
    document.addEventListener('click', function (event) {
        closeMenusOutside(event.target);
        const option = event.target.closest('.kb-theme button[data-kb-mode]');
        if (option) {
            const mode = option.dataset.kbMode;
            applyAppearance(mode);
            try {
                if (mode === 'system') localStorage.removeItem(storageKey);
                else localStorage.setItem(storageKey, mode);
            } catch (_) {
                // Keep the selection for this visit.
            }
            const menu = option.closest('details');
            menu.open = false;
            menu.querySelector('summary').focus();
        }
        const share = event.target.closest('.kb-share');
        if (share) sharePage(share);
    });

    async function sharePage(button) {
        const url = window.location.href;
        if (navigator.share) {
            try {
                await navigator.share({ title: document.title, url: url });
                return;
            } catch (error) {
                if (error.name === 'AbortError') return;
            }
        }
        try {
            await navigator.clipboard.writeText(url);
            const label = button.querySelector('.kb-trigger-text');
            const original = label.textContent;
            button.disabled = true;
            button.setAttribute('aria-label', button.dataset.copied);
            label.textContent = button.dataset.copied;
            setTimeout(function () {
                button.disabled = false;
                button.setAttribute('aria-label', original);
                label.textContent = original;
            }, 1800);
        } catch (_) {
            window.prompt(button.dataset.copy, url);
        }
    }
})();
