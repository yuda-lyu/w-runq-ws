# 規則帳本

本檔為套件設計與開發階段之規則帳本(藍圖),為要求程式碼須長成什麼樣,或由規格產出之測試(項目/說明/流程)有哪些,包含軸、單一擁有者、已知限制、破壞性變更紀錄,以及對應是哪些測試檔案或指令等,由agent自行編列、擴充與維護.當前已做到哪些記於`sgud/state/state.md`.過長時依類型拆為`rulebook_<類型>.md`,本檔只留索引.

## 範圍與詞彙

- 本套件為經WebSocket派送並以MongoDB保存之任務佇列套件;伺服端為`src/WRunqwsServer.mjs`,用戶端為`src/WRunqwsClient.mjs`;傳輸層為`w-converws`(伺服端與用戶端皆深層匯入其`src/`).
- 「連線」指一條由用戶端連入伺服端之WebSocket,於伺服端以傳輸層配發之`clientId`代表.
- 「主題」指用戶端傳入之`topic`字串,為遠端可控之輸入.
- 帳本之盤點指令皆於套件根目錄執行(不寫本機路徑);命中列中屬JSDoc內之提及者不算站點,站點只計程式行;狀態欄:已套/未套/部分/刻意不套.

## 規則

### R1 訂閱登記於套件自有之登記表,單位為「連線 × 主題」,不借用傳輸物件之事件命名空間

- 程式碼須長成:伺服端以`Map`(主題 → 訂閱該主題之`clientId`集合`Set`)記錄訂閱;`subTopic`、`unsubTopic`、派送皆只讀寫此表;任何以遠端字串為名之事件,不得經`wcs.on`、`wcs.off`、`wcs.once`、`wcs.emit`、`wcs.removeListener`、`wcs.removeAllListeners`登記、移除或觸發;不使用一般物件(`{}`)當以主題為鍵之表.
- 站點全集盤點:
  - `git grep -nE "wcs\.(on|once|off|emit|removeListener|removeAllListeners)\(" -- src/WRunqwsServer.mjs`:預期只有固定名稱之`connChange`、`execute`兩處監聽;出現以變數為事件名者即違反.
  - `git grep -nE "evEmit\(wcs" -- src/WRunqwsServer.mjs`:預期只有固定事件名`error`之回報站點.
  - `git grep -nE "new Map|new Set|= \{\}" -- src/WRunqwsServer.mjs`:以主題或`clientId`為鍵之表須為`Map`(`subs`、`backlogs`);`= {}`只允許出現於`opt = {}`之預設參數.
- 判準:已套.
- 測試:`test/api-topic-namespace.test.mjs`(各事件名與原型鏈名稱作主題時,伺服端監聽數不變、不偽造事件、不外洩、不被移除、仍可服務);`test/api-sub-registry.test.mjs`(登記語意).

### R2 訂閱語意:冪等、取消只移除自己、取消未訂閱為成功之無作為、關閉移除全部

- 程式碼須長成:
  - `subTopic`對同一連線同一主題冪等(登記一次,派送一份);
  - `unsubTopic`只移除該連線之登記,不影響同主題其他連線;取消未訂閱之主題回`'success'`且不改任何狀態;
  - 連線關閉時移除其全部登記:以`connChange`所帶之在線`clientId`清單比對,不在清單內者即自表中移除(不修改`w-converws`);非陣列參數忽略;待送項由R4之重送流程以`'disconnected'`逐筆回報後捨棄;
  - 主題之連線集合清空後,該主題之鍵一併刪除(不累積空項).
- 站點全集:`subscribe`、`unsubscribe`、`connChange`監聽(皆於`src/WRunqwsServer.mjs`),盤點:`git grep -nE "function (subscribe|unsubscribe)|'connChange'" -- src/WRunqwsServer.mjs`.
- 判準:已套.
- 測試:`test/api-sub-registry.test.mjs`(兩訂閱者取消順序、三訂閱者重複取消、重新訂閱、多主題、他主題不受影響、冪等、取消未訂閱、連線關閉後不收派送、重連不繼承、多主題關閉、反覆連線關閉、清空後可重用);`test/api-sub-registry-table.test.mjs`(清除後表內無殘留鍵).

### R3 `topic`須為非空字串,不合者回固定詞彙之`{ err }`,不寫入、不登記、不回顯值

- 程式碼須長成:`pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`delQueueByTopic`於進入各自處理前以`wsemi`之`isestr`檢查(只收原始字串且非空,不自寫等價函數);不合時回傳`{ err: 'invalid topic: must be a non-empty string' }`(固定詞彙,不含傳入值);不呼叫資料庫、不登記、不派送;合法字串(含`error`、`execute`、`__proto__`、`constructor`、含空白或`|`、任意長度、非英文)一律為一般主題.
- 站點全集:`FUNCS_WITH_TOPIC`(五個方法名);盤點:`git grep -nE "FUNCS_WITH_TOPIC|isestr" -- src/WRunqwsServer.mjs`,並核對其成員等於「讀取`topic`欄位且寫入或登記」之全部func.
- 判準:已套;`getQueueByTopic`(及`getQueueByID`等查詢類)未驗證輸入型別,列為範圍外(見狀態之已知缺口).
- 測試:`test/api-topic-validate.test.mjs`(14種無效形態 × 5個方法、整體輸入非物件、無值回顯、無資料庫呼叫、無錯誤事件、無效操作不影響既有訂閱、合法怪異主題).

### R4 派送在寫入成功之後、於`.then/.catch`之外執行;單一連線失敗不影響他連線與回傳

- 程式碼須長成:
  - `pushQueue`、`modifyQueue`於寫入成功後(以旗標記錄)才對訂閱該主題之每個`clientId`呼叫`wcs.pushTo(clientId, queue)`,載荷為`{ topic, id, input, output, state }`;回傳值於已寫入時恆為`'success'`;寫入失敗不派送且回`{ err }`;
  - 每個連線之傳送各自處置:`pushTo`之reject不得成為未處理之拒絕;容量類暫拒(`ERRS_CAPACITY`:`'server busy'`為本端外送數達上限,`'too many pending'`為對端組裝中訊息數或位元組達上限)者進該連線之待送佇列(先進先出),以`MS_BUSY_RETRY`毫秒起逐次加倍至`MS_BUSY_RETRY_MAX`之間隔重試,不丟棄、佇列內次序不變(暫拒前已送出者可能先到);其他reject經`error`事件回報`{ msg: 'can not deliver queue', err }`,其中`err`僅為`getDiagBriefErr`之安全摘要(不含主題、載荷);連線關閉後其待送項各經`pushTo`以`'disconnected'`回報後捨棄;
  - `error`事件之監聽器拋錯不影響派送與回傳(以`wsemi`之`evEmit`發出).
- 站點全集:`deliver`、`deliverTo`、`drain`、`reportDeliverError`與兩個派送呼叫點;盤點:`git grep -nE "deliver\(|deliverTo\(|drain\(|pushTo\(|can not deliver queue" -- src/WRunqwsServer.mjs`.
- 判準:已套.
- 測試:`test/api-deliver-isolation.test.mjs`(首位或末位連線拒絕、多連線同時失敗、非`Error`之拒絕值、恢復後正常、`error`監聽器拋錯、寫入失敗不派送、`modifyQueue`同、`server busy`與`too many pending`之待送與次序、關閉清除、多筆待重送時連線關閉各筆皆通報、無未處理之拒絕);`test/api-sub-registry.test.mjs`(載荷形狀、自己為訂閱者時先收到派送、無人訂閱不產生錯誤事件).

### R5 真實資料庫之端對端

- 程式碼須長成:真實`MongoDB`上,生產者與兩個消費者經真實用戶端完成訂閱、推送、派送、一方取消後只剩另一方收到、修改後落庫、無效主題回固定錯誤.
- 測試:`test/api-mongo-flow.test.mjs`(以`docker`起名稱前綴為`w-runqws-test-`之容器,測畢以`docker rm -f -v`移除並回驗;無`docker`時須明確失敗而非略過),由`test/tools/mongoFlowChild.mjs`於子行程執行真實用戶端.
- 判準:已套.

### R6 傳輸設定之轉傳:只轉傳傳輸相關鍵,本套件不另設傳輸預設

- 程式碼須長成:伺服端以`pick(opt, KEYS_TRANSPORT)`建`WConverwsServer`;`KEYS_TRANSPORT`含`port`、`host`、`heartbeatMs`、`verifyConn`與各上限鍵,並含已移除之`strSplitLength`、`maxPending`、`maxPayload`(使其照`w-converws`之規則拋錯而非靜默忽略);資料庫鍵(`mongoUrl`、`mongoDb`、`mongoCl`)不轉傳;`port`、`host`之預設與無效值處置依`w-converws`(`0`為系統配發、無效取`8080`、`host`預設`127.0.0.1`),本套件不改寫呼叫端之`opt`.
- 站點全集:`KEYS_TRANSPORT`與建構處;盤點:`git grep -nE "KEYS_TRANSPORT|new WConverwsServer" -- src/WRunqwsServer.mjs`.
- 判準:已套.`w-converws`新增傳輸鍵時須同步本清單,否則使用端給了也不生效.
- 測試:`test/api-transport.test.mjs`(轉傳鍵全集、資料庫鍵不轉傳、`port`與`host`之處置、`verifyConn`放行與拒絕、已移除鍵拋錯).

### R7 用戶端只把`deliver`模式之推送入列,權杖只經`getToken`

- 程式碼須長成:用戶端監聽`serverPush(data, ctx)`,僅`ctx.mode`為`'deliver'`且資料帶`topic`者進內部佇列(伺服端使用者自行`pushAll`、`pushTo`之其他推送不得被當成任務);不寫入`opt.token`(新版用戶端給了即建構時拋錯),驗證需求由呼叫端給`opt.getToken`.
- 盤點:`git grep -nE "serverPush|opt\.token|getToken" -- src/WRunqwsClient.mjs`(`opt.token`僅得出現於文件說明).
- 判準:已套.
- 測試:`test/api-client.test.mjs`(真實伺服端往返、其他模式之推送不入列、權杖驗證通過與拒絕).

### R8 用戶端佇列函數之送出上限:同時至多16筆,超出依呼叫順序等候

- 程式碼須長成:十二個佇列函數一律經`send(func, input)`;`send`於呼叫當下深拷貝輸入,經`wsemi`之`queue`限同時送出`N_INFLIGHT`(16)筆,任務落定(含reject)後釋放名額;`wcc.execute`只在佇列處理器內呼叫一次.
- 為何是16:傳輸層對每條連線之請求名額預設64,超過即以`'too many pending'`拒絕;名額於伺服端收到回覆確認後才釋放,同批到達之新請求可能早於釋放,故上限取值須使伺服端名額不小於其2倍(伺服端調低`maxInflightPerConn`時不得小於32).
- 盤點:`git grep -nE "wcc\.execute\(" -- src/WRunqwsClient.mjs`預期1處;`git grep -nE "return send\('" -- src/WRunqwsClient.mjs`預期12處.
- 判準:已套.
- 測試:`test/api-client.test.mjs`之`併發呼叫`(500筆併發全數成功且依序寫入、名額32仍成功、同時送出至多16筆、關閉時在途與等候者全數以`closed`落定、輸入快照、遭拒亦釋放名額).

## 測試與輔助工具對照

| 檔 | 內容 |
| --- | --- |
| `test/api-sub-registry.test.mjs` | R2、R4載荷 |
| `test/api-sub-registry-table.test.mjs` | R2(空項不殘留)、R3(無效主題不留登記);以建構期間攔截`Map`取得登記表本身,因對外行為看不出空項 |
| `test/api-topic-namespace.test.mjs` | R1 |
| `test/api-topic-validate.test.mjs` | R3 |
| `test/api-deliver-isolation.test.mjs` | R4 |
| `test/api-mongo-flow.test.mjs` | R5 |
| `test/api-transport.test.mjs` | R6 |
| `test/api-client.test.mjs` | R7、R8 |
| `test/tools/fakeWorm.mjs`、`fakeDbHook.mjs` | 記憶體內之資料庫替身,以模組解析掛鉤於匯入時換掉`w-orm-mongodb`;環境變數`RQ_SERVER_SRC`可指定另一份伺服端原始碼(用於修前紅之驗證) |
| `test/tools/serverHarness.mjs`、`rawClient.mjs` | 起真實`w-converws`伺服端(系統配發埠)與原始用戶端 |
| `test/tools/spyConverwsServer.mjs` | `w-converws`伺服端之假物件(經解析掛鉤取代),只記建構參數,不監聽埠;推送呼叫之觀察由`test/tools/serverHarness.mjs`之`spyPushTo`負責 |
| `test/tools/mongoContainer.mjs`、`mongoFlowChild.mjs` | R5之容器與子行程 |

執行:全套`npm test`(`mocha --parallel`);單檔以`mocha`直接指定該檔並帶`--timeout 180000`.

## 破壞性變更紀錄

- 2026-12-15:`topic`非空字串檢查(R3)、主題不再與伺服端事件共用命名空間(R1)、取消訂閱與連線關閉之語意(R2)、派送移至寫入之後且失敗隔離(R4);細節見`README.md`〈Breaking changes〉.
- 2026-12-16:改接`w-converws`新版傳輸(協定2),兩端須同時升級;事件、方法與選項之改名、預設只綁`127.0.0.1`、用戶端佇列函數於傳輸失敗時reject、實際連線網址不再附加`/?token=*`(R6、R7、R8);對照表與稽核指令見`README.md`〈Breaking changes〉.
