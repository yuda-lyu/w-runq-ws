//依賴之守門: src實際載入之外部套件與package.json之dependencies一致(不列未使用者, 不漏列須宣告者); 建置時不打包之套件皆由自有套件帶入
//自有套件(wsemi與w-開頭者)所帶入之第三方套件免宣告
//規格出處: sgud/rule/rulebook.md R14
import assert from 'assert'
import fs from 'fs'
import path from 'path'
import { builtinModules, createRequire } from 'module'
import { parse } from 'acorn'


let root = path.resolve(import.meta.dirname, '..')
let require = createRequire(import.meta.url)
let readJson = (fp) => JSON.parse(fs.readFileSync(fp, 'utf8'))

//isOwn, 是否為自有套件
let isOwn = (name) => name === 'wsemi' || name.startsWith('w-')

//pkgOf, 匯入來源所屬之套件名, 相對路徑與內建模組為null
let pkgOf = (s) => {
    if (/^(\.|\/|node:|file:)/.test(s)) {
        return null
    }
    let name = s.split('/').slice(0, s.startsWith('@') ? 2 : 1).join('/')
    return builtinModules.includes(name) ? null : name
}

//walk, 走訪語法樹之全部節點
let walk = (node, fn) => {
    if (Array.isArray(node)) {
        node.forEach((n) => walk(n, fn))
    }
    else if (node && typeof node.type === 'string') {
        fn(node)
        Object.values(node).forEach((n) => walk(n, fn))
    }
}

//importsOf, 程式碼所載入之外部套件(靜態匯入、轉出、動態匯入、require)
let importsOf = (code) => {
    let r = new Set()
    walk(parse(code, { ecmaVersion: 'latest', sourceType: 'module' }), (n) => {
        let src = null
        if (['ImportDeclaration', 'ExportNamedDeclaration', 'ExportAllDeclaration', 'ImportExpression'].includes(n.type)) {
            src = n.source
        }
        else if (n.type === 'CallExpression' && n.callee.name === 'require') {
            src = n.arguments[0]
        }
        if (src) {
            assert.strictEqual(typeof src.value, 'string', '匯入來源須為字串常數, 否則本守門看不到')
            r.add(pkgOf(src.value))
        }
    })
    r.delete(null)
    return r
}

//broughtBy, 自有套件之dependencies(逐層, 只沿自有套件往下)所帶入之套件
let broughtBy = (names) => {
    let r = new Set()
    let seen = new Set()
    let q = names.filter(isOwn)
    while (q.length > 0) {
        let name = q.pop()
        if (seen.has(name)) {
            continue
        }
        seen.add(name)
        let deps = Object.keys(readJson(path.join(root, 'node_modules', name, 'package.json')).dependencies || {})
        deps.forEach((d) => r.add(d))
        q.push(...deps.filter(isOwn))
    }
    return r
}


describe('unit-deps', function() {

    let deps = Object.keys(readJson(path.join(root, 'package.json')).dependencies)
    let used = new Set()

    before(function() {
        let files = fs.readdirSync(path.join(root, 'src'), { recursive: true }).map(String).filter((f) => /\.(mjs|js|cjs)$/.test(f))
        assert.ok(files.length >= 2, '前提: 有掃描到檔案')
        for (let f of files) {
            importsOf(fs.readFileSync(path.join(root, 'src', f), 'utf8')).forEach((v) => used.add(v))
        }
        assert.ok(used.has('wsemi') && used.has('w-conver-ws') && used.has('w-orm-mongodb'), `前提: 讀得到匯入, 實為${[...used]}`)
    })


    it('掃描器自測: 各種載入寫法皆讀得到, 內建模組與相對路徑不計', function() {
        let code = `
            import a from 'p1/src/x.mjs'
            import '@s/p2/y'
            export { b } from 'p3'
            export * from 'p4'
            let c = import('p5')
            let d = require('p6/z')
            import fs from 'fs'
            import path from 'node:path'
            import e from './local.mjs'
        `
        assert.deepStrictEqual([...importsOf(code)].sort(), ['@s/p2', 'p1', 'p3', 'p4', 'p5', 'p6'])
    })

    it('dependencies所列者皆為src所載入', function() {
        assert.deepStrictEqual(deps.filter((d) => !used.has(d)), [])
    })

    it('src所載入者皆列於dependencies, 或由所列之自有套件帶入', function() {
        let brought = broughtBy(deps)
        assert.deepStrictEqual([...used].filter((d) => !deps.includes(d) && !brought.has(d)), [])
    })

    it('建置時不打包之套件(建置產物於執行期載入)皆由所列之自有套件帶入, 且可解析', function() {
        let code = fs.readFileSync(path.join(root, 'toolg', 'gDistRollup.mjs'), 'utf8')
        let external = null
        walk(parse(code, { ecmaVersion: 'latest', sourceType: 'module' }), (n) => {
            if (n.type === 'Property' && n.key.name === 'external') {
                external = n.value.elements.map((e) => e.value)
            }
        })
        let pkgs = external.map(pkgOf).filter((v) => v !== null)
        assert.deepStrictEqual(pkgs.sort(), ['mongodb', 'ws'])
        let brought = broughtBy(deps)
        for (let p of pkgs) {
            assert.ok(deps.includes(p) || brought.has(p), p)
            assert.ok(require.resolve(p), p)
        }
    })

})
