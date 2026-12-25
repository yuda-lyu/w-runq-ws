# 狀態

本檔記載當前已開發功能之最新狀態(現況),規則帳本(`sgud/rule/rulebook.md`)為藍圖,兩者比對即知尚未做到者.只記現況,不寫過程(過程寫入`sgud/exp/experience.md`).

## 功能現況

| 功能 | 做到哪裡 | 規則帳本 | 測試檔 |
| --- | --- | --- | --- |
| 傳輸層改接`w-conver-ws`新版(協定2) | 已完成:伺服端只轉傳傳輸相關鍵、`ctx.clientId`、`pm.resolve`、`connChange`、`pushTo`;用戶端收`serverPush`、權杖改由`getToken`;兩端須同時升級 | R6、R7、R8 | `test/api-transport.test.mjs`、`test/api-client.test.mjs` |
| 伺服端主題訂閱登記(連線 × 主題,`Map`) | 已完成:`subTopic`冪等、`unsubTopic`只移除自己、連線關閉移除全部登記與待送項 | R1、R2 | `test/api-sub-registry.test.mjs`、`test/api-topic-namespace.test.mjs` |
| 主題不借用伺服端事件命名空間 | 已完成:任意非空字串(含`error`、`execute`、`connChange`、`clientPush`、`__proto__`)皆為一般主題 | R1 | `test/api-topic-namespace.test.mjs` |
| `topic`檢查 | 已完成:`pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`getQueueByTopic`、`delQueueByTopic`須為非空字串,否則回固定詞彙之`{ err }` | R3 | `test/api-topic-validate.test.mjs` |
| 傳入條件值檢查 | 已完成:`id`、`ids`只收非空字串(純空白放行,只查無資料;`ids`空陣列無作為);`find`只收一般物件、佇列欄位之鍵與原始值,空物件(查詢與刪除皆)拒收;不合者不呼叫資料庫 | R9 | `test/api-input-validate.test.mjs`、`test/api-mongo-input.test.mjs` |
| 用戶端之傳輸改寫檢查 | 已完成:`WRunqwsClient`之`getQueueByMatches`、`delQueueByMatches`於送出前拒收會被改寫成放寬條件者(`undefined`、函數、Symbol、`NaN`、`±Infinity`、Invalid Date、Symbol鍵、非一般物件) | R9 | `test/api-client-find.test.mjs` |
| 寫入結果判讀 | 已完成:六個寫入站點讀ORM結果,未寫入者回固定詞彙之`{ err }`且不派送;`mongoUrl`帶`w=0`者不以寫入計數判失敗 | R11 | `test/api-write-result.test.mjs`、`test/api-mongo-input.test.mjs` |
| `modifyQueue`以紀錄為準 | 已完成:先讀紀錄,不存在或主題不符即拒(不寫入、不派送、不新增),派送主題與`input`取紀錄值;`save`不開`autoInsert` | R10 | `test/api-input-validate.test.mjs`、`test/api-mongo-input.test.mjs` |
| 派送與失敗隔離 | 已完成:寫入成功後派送、單一連線失敗不影響他連線與回傳;容量類暫拒(`server busy`、`too many pending`)進該連線之待送列依序重送(加倍退避),其他失敗經`error`事件回報安全摘要 | R4 | `test/api-deliver-isolation.test.mjs`、`test/api-sub-registry.test.mjs` |
| 登記表無殘留項 | 已完成:退訂至無人訂閱、連線關閉後該主題之鍵自表移除;無效主題不留登記 | R2、R3 | `test/api-sub-registry-table.test.mjs` |
| 用戶端之佇列函數 | 已完成:十二個函數經同時至多16筆之閘送出(依呼叫順序等候,呼叫當下深拷貝輸入);傳輸失敗以reject回報;提供`close` | R8 | `test/api-client.test.mjs` |
| 真實資料庫端對端 | 已完成:`docker`之`MongoDB`容器 + 真實用戶端 | R5 | `test/api-mongo-flow.test.mjs` |

最近一次驗證:2026-12-26,`npm test` 516 passing、0 failing;程式未改,只升依賴:`ws` 8.23.4(該套件之安全修正)、`w-conver-ws` 1.0.127、`w-orm-mongodb` 1.2.88、`wsemi` 1.9.127.

前一次:2026-12-17,`npm test`512 passing、0 failing、0 pending(最終樹連跑3次,另`--no-parallel`一次相同),`eslint`(`src`、`test`、`toolg`)0問題;版本`w-conver-ws`1.0.119、`wsemi`1.9.116、`w-orm-mongodb`1.2.80,本套件`package.json`版本1.0.119未改.用戶端檢查與寫入判讀之改動行機械變異136個(不含需`docker`之2個測試檔)全數轉殺.`test/api-mongo-flow.test.mjs`、`test/api-mongo-input.test.mjs`需`docker`.

## 已知缺口與待辦

- `modifyQueue`每次多一次資料庫讀取(`w-orm-mongodb`每個操作各建一次連線),延遲增幅未量測.
- 傳輸改寫之檢查只在`WRunqwsClient`:直接以`w-conver-ws`用戶端呼叫者,`find`中值為`undefined`之鍵仍被移除而條件放寬(R9).
- 資料庫以例外回報之寫入失敗仍回其訊息之`{ err }`(固定詞彙只用於`resolve`而未寫入者與`pushQueue`之唯一索引衝突,R11);寫入結果失敗之原因伺服端不另記錄.
- `mongoUrl`帶`w=0`者,未插入與讀取後被刪除無從得知,照回`'success'`並派送(R11).
- 用戶端之`find`僅含自身屬性之類別實例雖可原樣送達,亦拒收(R9;是否改為放行待裁示).
- 權限模型(哪個連線可操作哪個主題或哪筆資料)不在本套件:通過`verifyConn`者可呼叫全部佇列函數、操作任意主題.
- 每條連線可訂閱之主題數無上限(登記表隨之成長,至連線關閉釋放).
- 傳輸層分塊:單筆佇列資料達2MiB以上時,其後緊接之小筆可能先送達(派送與用戶端呼叫兩向皆然);1MiB以內保持次序;經暫拒後重送之大筆亦可能晚到.需嚴格次序者勿放大筆資料,或待傳輸層提供依序推送(待裁示).
- 同一連線併發上傳大筆輸入合計超過伺服端`maxPendingBytesPerConn`(預設100MiB)時,超出之呼叫reject`too many pending`(未寫入);舊版傳輸無此上限.本套件不另設傳輸預設(R6),由使用端調高(待裁示是否改由本套件設較大預設).
- `execute`之監聽者未落定`pm`(如未知之func)時,該請求占一個傳輸層名額直到連線關閉.
- `modifyQueue`讀取紀錄與寫入之間不加鎖:他方於其間刪除者回`can not find id`;直接改資料庫者改動紀錄之`topic`或`input`時派送舊值.
- 理論路徑未實測於真實資料庫:`worm`之方法若同步拋錯(真實`w-orm-mongodb`之`insert`、`save`、`delAll`、`select`皆為`async`函式,不會同步拋錯),`execute`監聽者將拒絕而不回覆;現有假資料庫亦為`async`.
- 用戶端重連後不會自動重訂主題(須於`connOpen`事件內訂閱).
- 身分驗證:本套件不驗證權杖,只呼叫使用方注入之`verifyConn`;未給者依`w-conver-ws`預設全部放行,需對外服務者須自行提供.

## 版本與發布

發布由使用者另行處理(`dist/`由發布流程產製);傳入條件值收窄(含用戶端檢查與寫入結果判讀)未重建`dist/`與`docs/`,`package.json`版本未改.
