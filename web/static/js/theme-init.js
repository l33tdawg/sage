try {
    if (localStorage.getItem('sage-theme') === 'light') {
        document.documentElement.setAttribute('data-theme', 'light');
    }
} catch (e) {}
