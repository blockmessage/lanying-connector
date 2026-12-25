const fs = require('fs');
const os = require('os');
const path = require('path');

const versions = path.resolve(process.env.GITBOOK_DIR || path.join(os.homedir(), '.gitbook'), 'versions');
const runtime = path.join(versions, '3.2.3');
if (!fs.existsSync(runtime)) {
    console.error('GitBook 3.2.3 is required. Run gitbook install first.');
    process.exit(1);
}

const gitbook = require(runtime);
const yaml = require(require.resolve('js-yaml', { paths: [fs.realpathSync(runtime)] }));

// Preserve the spelling of scalar IDs and descriptions, including dates and leading zeros.
const scalarText = new yaml.Type('!scalarText', { kind: 'scalar', resolve: text => text !== '<<' });
const textSchema = new yaml.Schema({
    include: [new yaml.Schema({ implicit: [scalarText] }), yaml.DEFAULT_SAFE_SCHEMA],
    explicit: ['int', 'float', 'timestamp', 'bool', 'null'].map(tag =>
        new yaml.Type('tag:yaml.org,2002:' + tag, { kind: 'scalar' }))
});

// Use GitBook's YAML dependency, including quoted keys, comments and multiline values.
// Resolve YAML merge keys as GitBook does, with only safe types enabled.
function articleMetadata(root, source) {
    const text = fs.readFileSync(path.join(root, source), 'utf8').replace(/^\uFEFF/, '').replace(/\r\n?/g, '\n');
    const header = /^(---|= yaml =)[ \t]*\n/.exec(text);
    if (!header) return {};
    const body = text.slice(header[0].length);
    const end = /^(---|= yaml =|\.\.\.)[ \t]*$/m.exec(body);
    if (!end) throw new Error('Unclosed YAML header: ' + source);
    const frontmatter = body.slice(0, end.index);
    let fields;
    try {
        fields = yaml.safeLoad(frontmatter) || {};
        const textKeys = ['entity_id', 'description'].filter(key =>
            typeof fields[key] === 'number' || typeof fields[key] === 'boolean' || fields[key] instanceof Date);
        if (textKeys.length) {
            const original = yaml.safeLoad(frontmatter, { schema: textSchema });
            for (const key of textKeys) fields[key] = original[key];
        }
    } catch (error) {
        throw new Error('Invalid YAML header: ' + source);
    }
    if (typeof fields !== 'object' || Array.isArray(fields)) throw new Error('Expected YAML mapping: ' + source);
    const visibility = String(fields.visibility === undefined ? 'public' : fields.visibility).trim().toLowerCase();
    const draft = String(fields.draft === undefined ? false : fields.draft).trim().toLowerCase();
    const status = String(fields.status || '').trim().toLowerCase();
    if (visibility !== 'public' || !['false', 'no', '0'].includes(draft) || ['draft', 'private'].includes(status)) {
        return { hidden: true };
    }
    const metadata = {};
    if (fields.updated_at instanceof Date) {
        metadata.updated_at = fields.updated_at.toISOString().replace('.000Z', 'Z');
    }
    for (const key of ['entity_id', 'subject', 'updated_at', 'description']) {
        if (typeof fields[key] === 'string' && fields[key].trim()) metadata[key] = fields[key].trim();
    }
    return metadata;
}

function readEdition(book, name, inputs) {
    const summary = book.getSummary();
    const root = path.join(process.argv[2], book.getLanguage());
    const summaryPath = summary.getFile().getPath() || book.getConfig().getValue('structure.summary') || 'SUMMARY.md';
    const readme = book.getReadme().getFile().getPath();
    if (!summary.getFile().getPath() && !book.isContentFileIgnored(summaryPath)) {
        throw new Error('Missing language summary: ' + book.getLanguage() + '/' + summaryPath);
    }

    // Match the inventory exactly, even on case-insensitive filesystems.
    const files = new Set(inputs.articles);
    const ignored = new Set(inputs.ignored);
    const known = source => files.has(source) || ignored.has(source);
    const metadata = new Map();
    function publicFields(source) {
        if (!files.has(source) || book.isContentFileIgnored(source)) return;
        if (!metadata.has(source)) metadata.set(source, articleMetadata(root, source));
        const fields = metadata.get(source);
        if (!fields.hidden) return fields;
    }
    const homeFields = publicFields(readme);
    if (!homeFields || !publicFields(summaryPath)) {
        throw new Error('Language homepage and summary must be public: ' + book.getLanguage());
    }

    const sources = Object.create(null);
    sources[readme] = { fields: homeFields, children: [], trail: [] };
    let normalizedLinks = false;
    let removed = 0;
    const lines = ['# Summary', ''];
    const escape = value => value.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    const label = value => escape(value.replace(/[\r\n]+/g, ' ')).replace(/[\\\x60*_[\]]/g, '\\$&');

    // Console URL-encodes paths. GitBook uses literal filenames.
    function localPath(source) {
        let decoded;
        try { decoded = decodeURIComponent(source); } catch (error) { return source; }
        if (decoded === source || !known(decoded)) return source;
        if (known(source)) {
            throw new Error('Ambiguous SUMMARY link: ' + source + ' and ' + decoded
                + ' both exist. Choose an unambiguous filename and update the link.');
        }
        normalizedLinks = true;
        return decoded;
    }

    // One public tree. A page has one primary trail, but every occurrence is a link.
    function entries(items, trail, depth) {
        items.forEach(article => {
            const title = article.getTitle();
            const original = article.getPath();
            let ref = article.getRef();
            const anchor = article.getAnchor() || '';
            const source = original && localPath(original);
            let next = trail;
            const document = source && (known(source) || inputs.extensions.includes(path.extname(source).toLowerCase()));
            if (document && !publicFields(source)) {
                if (!known(source)) {
                    console.warn('Missing article in ' + book.getLanguage() + '/' + summaryPath
                        + ': ' + source + '. Check the exact path and case.');
                }
                removed++;
                entries(article.getArticles(), trail, depth);
                return;
            }
            // GitBook can truncate a raw filename before the extension.
            if (source && (/[#<>()\r\n]/.test(source) || (anchor && known(source + anchor)))) {
                throw new Error('Unsupported GitBook filename in ' + summaryPath + ': ' + source + anchor
                    + '. Use a simple filename and update its references.');
            }
            if (document) {
                if (source !== original) ref = source + anchor;
                if (source === readme && !anchor) {
                    if (!sources[readme].title) sources[readme].title = title;
                } else {
                    const parent = trail.length ? trail[trail.length - 1].path : readme;
                    const link = { path: source, title, anchor };
                    sources[parent].children.push(link);
                    if (source !== readme) {
                        next = trail.concat(link);
                        if (!sources[source]) {
                            sources[source] = { fields: metadata.get(source), title, children: [], trail: next };
                        }
                    }
                }
            }
            const text = ref ? '[' + label(title) + '](<' + escape(ref) + '>)' : label(title);
            lines.push('    '.repeat(depth) + '* ' + text);
            entries(article.getArticles(), next, depth + 1);
        });
    }
    summary.getParts().forEach(part => {
        if (part.getTitle()) lines.push('## ' + label(part.getTitle()), '');
        entries(part.getArticles(), [], 0);
        lines.push('');
    });
    const ignoredListings = [];
    for (const parent of Object.keys(sources)) {
        const count = sources[parent].children.length;
        for (let i = 1; i * inputs.pageSize < count; i++) {
            const page = path.join(path.dirname(parent), 'page-' + (i + 1) + '.md');
            if (book.isContentFileIgnored(page)) ignoredListings.push(page);
        }
    }
    const rewrite = removed || normalizedLinks ? lines.join('\n') : null;
    return { name, summary: summaryPath, sources, ignoredListings, readme, rewrite, removed };
}

const book = gitbook.Book.createForFS(gitbook.createNodeFS(path.resolve(process.argv[2]))).setLogLevel('error');
gitbook.Parse.parseBook(book).then(parsed => {
    const editions = {};
    const inputs = JSON.parse(fs.readFileSync(0, 'utf8'));
    parsed.getLanguages().getList().forEach((language, code) => {
        editions[code] = readEdition(parsed.getBooks().get(code), language.getTitle(), inputs[code]);
    });
    fs.writeFileSync(process.argv[3], JSON.stringify(editions));
}).catch(error => {
    console.error(error.stack);
    process.exitCode = 1;
});
