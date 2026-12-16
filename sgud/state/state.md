# 狀態

本檔記載當前已開發功能之最新狀態(現況),規則帳本(`sgud/rule/rulebook.md`)為藍圖,兩者比對即知尚未做到者.只記現況,不寫過程(過程寫入`sgud/exp/experience.md`).

## 功能現況

| 功能 | 做到哪裡 | 規則帳本 | 測試檔 |
| --- | --- | --- | --- |
| 傳輸層改接`w-converws`新版(協定2) | 已完成:伺服端只轉傳傳輸相關鍵、`ctx.clientId`、`pm.resolve`、`connChange`、`pushTo`;用戶端收`serverPush`、權杖改由`getToken`;兩端須同時升級 | R6、R7、R8 | `test/api-transport.test.mjs`、`test/api-client.test.mjs` |
| 伺服端主題訂閱登記(連線 × 主題,`Map`) | 已完成:`subTopic`冪等、`unsubTopic`只移除自己、連線關閉移除全部登記與待送項 | R1、R2 | `test/api-sub-registry.test.mjs`、`test/api-topic-namespace.test.mjs` |
| 主題不借用伺服端事件命名空間 | 已完成:任意非空字串(含`error`、`execute`、`connChange`、`clientPush`、`__proto__`)皆為一般主題 | R1 | `test/api-topic-namespace.test.mjs` |
| `topic`檢查 | 已完成:`pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`delQueueByTopic`須為非空字串,否則回固定詞彙之`{ err }` | R3 | `test/api-topic-validate.test.mjs` |
| 派送與失敗隔離 | 已完成:寫入成功後派送、單一連線失敗不影響他連線與回傳;容量類暫拒(`server busy`、`too many pending`)進該連線之待送列依序重送(加倍退避),其他失敗經`error`事件回報安全摘要 | R4 | `test/api-deliver-isolation.test.mjs`、`test/api-sub-registry.test.mjs` |
| 登記表無殘留項 | 已完成:退訂至無人訂閱、連線關閉後該主題之鍵自表移除;無效主題不留登記 | R2、R3 | `test/api-sub-registry-table.test.mjs` |
| 用戶端之佇列函數 | 已完成:十二個函數經同時至多16筆之閘送出(依呼叫順序等候,呼叫當下深拷貝輸入);傳輸失敗以reject回報;提供`close` | R8 | `test/api-client.test.mjs` |
| 真實資料庫端對端 | 已完成:`docker`之`MongoDB`容器 + 真實用戶端 | R5 | `test/api-mongo-flow.test.mjs` |

最近一次驗證:2026-12-16,套件版本1.0.117(本輪未改版號),`w-converws` 1.0.118,`wsemi` 1.9.115,`w-orm-mongodb` 1.2.78.`npm test`全套(含需`docker`之真實資料庫端對端案)199案0失敗、0略過;`test/api-client.test.mjs`與`test/api-deliver-isolation.test.mjs`另連跑20次皆綠.傳輸層改接之改動曾以發布包解開目錄不平行跑過,其改動行之機械變異(排除需`docker`之檔)皆殺掉或經查為等價.

## 已知缺口與待辦

- `getQueueByTopic`、`getQueueByID`、`delQueueByID`、`delQueueByMatches`等其他func把用戶端傳入之值(含物件形態)原樣交給`worm`之查詢或刪除條件,未驗證型別;建議比照R3補檢查(待裁示).
- `modifyQueue`派送至用戶端自報之`topic`,未核對該`topic`是否為`id`所屬佇列之主題;任何已連線之用戶端可藉此對任意主題之訂閱者派送(待裁示).
- 每條連線可訂閱之主題數無上限(登記表隨之成長,至連線關閉釋放).
- 傳輸層分塊:單筆佇列資料達2MiB以上時,其後緊接之小筆可能先送達(派送與用戶端呼叫兩向皆然);1MiB以內保持次序;經暫拒後重送之大筆亦可能晚到.需嚴格次序者勿放大筆資料,或待傳輸層提供依序推送(待裁示).
- 同一連線併發上傳大筆輸入合計超過伺服端`maxPendingBytesPerConn`(預設100MiB)時,超出之呼叫reject`too many pending`(未寫入);舊版傳輸無此上限.本套件不另設傳輸預設(R6),由使用端調高(待裁示是否改由本套件設較大預設).
- `execute`之監聽者未落定`pm`(如未知之func)時,該請求占一個傳輸層名額直到連線關閉.
- 理論路徑未實測於真實資料庫:`worm`之方法若同步拋錯(真實`w-orm-mongodb`之`insert`、`save`、`delAll`、`select`皆為`async`函式,不會同步拋錯),`execute`監聽者將拒絕而不回覆;現有假資料庫亦為`async`.
- 用戶端重連後不會自動重訂主題(須於`connOpen`事件內訂閱).
- 身分驗證:本套件不驗證權杖,只呼叫使用方注入之`verifyConn`;未給者依`w-converws`預設全部放行,需對外服務者須自行提供.

## 版本與發布

發布由使用者另行處理;本輪`dist/`已重建,`docs/`未重建,`package.json`版本未改.
