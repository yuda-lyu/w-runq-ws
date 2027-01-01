# 狀態

本檔記載當前已開發功能之最新狀態(現況),規則帳本(`sgud/rule/rulebook.md`)為藍圖,兩者比對即知尚未做到者.只記現況,不寫過程(過程寫入`sgud/exp/experience.md`).

## 功能現況

| 功能 | 做到哪裡 | 規則帳本 | 測試檔 |
| --- | --- | --- | --- |
| 傳輸層改接`w-conver-ws`新版(協定2) | 已完成:兩端只轉傳傳輸相關鍵、`ctx.clientId`、`pm.resolve`、`connChange`、`pushTo`;用戶端收`serverPush`、權杖改由`getToken`;兩端須同時升級.晚於1.0.135者以`w-conver-ws` 1.0.133以上轉傳`maxConns`,並隨其發連不上之通知 | R6、R7、R8 | `test/api-transport.test.mjs`、`test/api-client.test.mjs` |
| 伺服端主題訂閱登記(連線 × 主題,`Map`) | 已完成:`subTopic`冪等、`unsubTopic`只移除自己、連線關閉移除全部登記與待送項 | R1、R2 | `test/api-sub-registry.test.mjs`、`test/api-topic-namespace.test.mjs` |
| 停止伺服器 | 已完成:`stop()`當下清空訂閱登記與各連線之待送列(待送者各通報一則),其後不再派送、重送與登記訂閱 | R2、R4 | `test/api-server-stop.test.mjs` |
| 建構選項之檢測 | 已完成:兩端`opt`須為一般物件;`mongoUrl`、`mongoDb`、`mongoCl`、`port`、`host`、`url`給了而無效即拋錯,`takeNumLimit`無效取預設;傳輸之選項先檢測再建資料庫物件 | R6、R13 | `test/api-opt.test.mjs` |
| 主題不借用伺服端事件命名空間 | 已完成:任意非空字串(含`error`、`execute`、`connChange`、`clientPush`、`__proto__`)皆為一般主題 | R1 | `test/api-topic-namespace.test.mjs` |
| `topic`檢查 | 已完成:`pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`getQueueByTopic`、`delQueueByTopic`須為不含NUL與孤立代理碼元之非空字串,否則回固定詞彙之`{ err }` | R3 | `test/api-topic-validate.test.mjs` |
| 傳入條件值檢查 | 已完成:`id`、`ids`、`state`只收非空字串(純空白放行;`ids`空陣列無作為),各字串與`find`之字串值不收NUL與孤立代理碼元(與資料庫層之條件檢核一致);`find`只收一般物件、佇列欄位之鍵與原始值,空物件(查詢與刪除皆)拒收;不合者不呼叫資料庫 | R9 | `test/api-input-validate.test.mjs`、`test/api-mongo-input.test.mjs` |
| 用戶端之傳輸改寫檢查 | 已完成:`WRunqwsClient`之`getQueueByMatches`、`delQueueByMatches`於送出前拒收會被改寫成放寬條件者(`undefined`、函數、Symbol、`NaN`、`±Infinity`、Invalid Date、Symbol鍵、非一般物件);十二個佇列函數另於送出前拒收含NUL或孤立代理碼元之條件字串,`pushQueue`之`input`與`modifyQueue`之`output`本身送達後消失或不可序列化者亦拒收 | R9 | `test/api-client-find.test.mjs`、`test/api-client-input.test.mjs` |
| 資料庫失敗之回報 | 已完成:各站以例外回報者與六個寫入站點之未寫入結果皆回固定詞彙之`{ err }`且不派送;原錯誤與未寫入之原因(憑證已遮除)皆經伺服端`error`事件通報;`mongoUrl`之`w`為0者(判定同資料庫驅動)不以寫入計數判失敗 | R11 | `test/api-db-error.test.mjs`、`test/api-write-result.test.mjs`、`test/api-mongo-input.test.mjs` |
| 依`ids`之查詢與刪除 | 已完成:每批至多500個`id`依序執行,回傳依`ids`逐一對應;任一批失敗即停止並回錯 | R15 | `test/api-ids-batch.test.mjs`、`test/api-mongo-input.test.mjs` |
| `modifyQueue`以紀錄為準 | 已完成:先讀紀錄,不存在或主題不符即拒(不寫入、不派送、不新增),派送主題與`input`取紀錄值;`save`不開`autoInsert` | R10 | `test/api-input-validate.test.mjs`、`test/api-mongo-input.test.mjs` |
| 派送與失敗隔離 | 已完成:寫入成功後派送、單一連線失敗不影響他連線與回傳;容量類暫拒(`server busy`、`too many pending`)進該連線之待送列依序重送(加倍退避),其他失敗經`error`事件回報安全摘要 | R4 | `test/api-deliver-isolation.test.mjs`、`test/api-sub-registry.test.mjs` |
| 登記表無殘留項 | 已完成:退訂至無人訂閱、連線關閉後該主題之鍵自表移除;無效主題不留登記 | R2、R3 | `test/api-sub-registry-table.test.mjs` |
| 用戶端之佇列函數 | 已完成:十二個函數經同時至多16筆之閘送出(依呼叫順序等候,呼叫當下深拷貝輸入);傳輸失敗以reject回報;提供`close` | R8 | `test/api-client.test.mjs` |
| 用戶端之取件(`queueChange`) | 已完成:監聽者同步拋錯或非同步拒絕即經`error`事件通報並釋放名額,`cb`每筆只生效一次,無監聽者不停滯,資料為收到當下之快照,大量積壓(同步`cb`、移除監聽者、逐筆拋錯)不停滯(由`wsemi` `queue`之非遞迴派發保證) | R7、R12 | `test/api-client-queue.test.mjs`、`test/api-client.test.mjs` |
| 依賴清單 | 已完成:`dependencies`只列`src`實際載入者(`ws`由`w-conver-ws`帶入,不另列) | R14 | `test/unit-deps.test.mjs` |
| 真實資料庫端對端 | 已完成:`docker`之`MongoDB`容器 + 真實用戶端 | R5 | `test/api-mongo-flow.test.mjs` |

最近一次驗證:2027-01-02(輸入與佇列之副本改用 wsemi `cloneData`,型別陣列不再與呼叫端共用記憶體;伺服端轉傳`maxConns`;w-conver-ws 1.0.133、wsemi 1.9.137),`npm test` 792 passing、0 failing、0 pending(19檔,含需`docker`之2檔),`eslint`(`src`、`test`)0問題.

- 版本:`w-conver-ws` 1.0.132、`w-orm-mongodb` 1.2.95、`wsemi` 1.9.135;本套件`package.json`版本1.0.133未改.
- 移除本套件之名額計數:改動行機械變異3個全殺;10萬筆積壓之量測見`sgud/exp/experience.md`.兩處`queue`傳`useSnapshot: false`後,積壓之交付結果逐項相同.

前一次:2026-12-31,`npm test` 789 passing;有效輸入之新舊對拍390項與隨機操作1600次皆0項不同,改動行機械變異抽樣200個(存活4個:1個補案後被殺,3個等價).

`test/api-mongo-flow.test.mjs`、`test/api-mongo-input.test.mjs`需`docker`.

## 已知缺口與待辦

- `modifyQueue`每次多一次資料庫讀取(`w-orm-mongodb`每個操作各建一次連線),延遲增幅未量測.
- 傳輸改寫之檢查只在`WRunqwsClient`:直接以`w-conver-ws`用戶端呼叫者,`find`中值為`undefined`之鍵仍被移除而條件放寬(R9).
- 寫入內容之內層,與`option`各欄,送達後會消失之值(函數、Symbol)成為缺鍵或`null`而不報錯;只檢查`pushQueue`之`input`與`modifyQueue`之`output`本身(R9).
- `pushQueue`固定寫入`ready`,不設初始`state`之選項(主控2026-12-31裁定:無使用端需求).
- `mongoUrl`帶`w=0`者,未插入與讀取後被刪除無從得知,照回`'success'`並派送(R11).
- 用戶端之`find`僅含自身屬性之類別實例雖可原樣送達,亦拒收(R9;主控 2027-01-01 定維持拒收:條件物件只收一般物件,與跨套件之輸入檢測規定一致).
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
