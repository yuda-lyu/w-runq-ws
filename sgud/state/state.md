# 狀態

本檔記載當前已開發功能之最新狀態(現況),規則帳本(`sgud/rule/rulebook.md`)為藍圖,兩者比對即知尚未做到者.只記現況,不寫過程(過程寫入`sgud/exp/experience.md`).

## 功能現況

| 功能 | 做到哪裡 | 規則帳本 | 測試檔 |
| --- | --- | --- | --- |
| 伺服端主題訂閱登記(連線 × 主題,`Map`) | 已完成:`subTopic`冪等、`unsubTopic`只移除自己、連線關閉移除全部登記 | R1、R2 | `test/api-sub-registry.test.mjs`、`test/api-topic-namespace.test.mjs` |
| 主題不借用伺服端事件命名空間 | 已完成:任意非空字串(含`error`、`execute`、`clientChange`、`__proto__`)皆為一般主題 | R1 | `test/api-topic-namespace.test.mjs` |
| `topic`檢查 | 已完成:`pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`delQueueByTopic`須為非空字串,否則回固定詞彙之`{ err }` | R3 | `test/api-topic-validate.test.mjs` |
| 派送與失敗隔離 | 已完成:寫入成功後派送、單一連線失敗不影響他連線與回傳、失敗經`error`事件回報安全摘要 | R4 | `test/api-deliver-isolation.test.mjs`、`test/api-sub-registry.test.mjs` |
| 登記表無殘留項 | 已完成:退訂至無人訂閱、連線關閉後該主題之鍵自表移除;無效主題不留登記;每個請求恰回覆一次 | R2、R3、R4 | `test/api-sub-registry-table.test.mjs`、`test/api-deliver-isolation.test.mjs` |
| 真實資料庫端對端 | 已完成:`docker`之`MongoDB`容器 + 真實用戶端 | R5 | `test/api-mongo-flow.test.mjs` |
| 用戶端(`WRunqwsClient`) | 行為未改(僅更新JSDoc說明主題條件與訂閱語意) | — | 經`test/api-mongo-flow.test.mjs`之真實用戶端間接涵蓋 |

最近一次驗證:2026-12-15,套件版本1.0.116,`w-converws` 1.0.117,`wsemi` 1.9.113,`mocha`全套(含需`docker`之真實資料庫端對端案)157案連跑多次全綠(0失敗、0略過);對`src/WRunqwsServer.mjs`之改動行機械變異102個全殺,另手寫之設計性變異11個全殺.`test/api-mongo-flow.test.mjs`曾於首輪全套崩潰1次(子行程輸出被截斷,父行程解析失敗),已加診斷與暖機,屬已緩解、未證實根除.

## 已知缺口與待辦

- `getQueueByTopic`、`getQueueByID`、`delQueueByID`、`delQueueByMatches`等其他func把用戶端傳入之值(含物件形態)原樣交給`worm`之查詢或刪除條件,未驗證型別;建議比照R3補檢查(待裁示).
- `modifyQueue`派送至用戶端自報之`topic`,未核對該`topic`是否為`id`所屬佇列之主題;任何已連線之用戶端可藉此對任意主題之訂閱者派送(待裁示).
- 每條連線可訂閱之主題數無上限(登記表隨之成長,至連線關閉釋放).
- 底層`w-converws`之限制(本套件不改,已列回饋):不支援之`_mode`會使其把整份輸入交給伺服端之`error`事件;經送出回呼回報之錯誤(`can not send message`)以原始錯誤物件交給`error`事件;`WConverwsServer`不提供單一連線關閉事件,故登記清除依`clientChange`之連線陣列與各連線`sendData`之同一性.
- 理論路徑未實測於真實資料庫:`worm`之方法若同步拋錯(真實`w-orm-mongodb`之`insert`、`save`、`delAll`、`select`皆為`async`函式,不會同步拋錯),`execute`監聽者將拒絕而不回覆;現有假資料庫亦為`async`.
- `opt.authenticate`文件有列但從未被呼叫(README已註明);`WConverwsServer`綁定全部網路介面且不收`port: 0`(以`0`會退為預設埠);JSDoc之`opt.url/db/cl`與程式實讀之`mongoUrl/mongoDb/mongoCl`不一致(本輪規定不改選項讀取,僅記錄).
- 用戶端重連後不會自動重訂主題(須於`open`事件內訂閱);用戶端無關閉方法.

## 版本與發布

發布由使用者另行處理;本輪未更動`package.json`版本、`dist/`與`docs/`.
