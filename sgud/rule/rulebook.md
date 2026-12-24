# 規則帳本

本檔為套件設計與開發階段之規則帳本(藍圖),為要求程式碼須長成什麼樣,或由規格產出之測試(項目/說明/流程)有哪些,包含軸、單一擁有者、已知限制、破壞性變更紀錄,以及對應是哪些測試檔案或指令等,由agent自行編列、擴充與維護.當前已做到哪些記於`sgud/state/state.md`.過長時依類型拆為`rulebook_<類型>.md`,本檔只留索引.

## 範圍與詞彙

- 本套件為經WebSocket派送並以MongoDB保存之任務佇列套件;伺服端為`src/WRunqwsServer.mjs`,用戶端為`src/WRunqwsClient.mjs`;傳輸層為`w-conver-ws`(伺服端與用戶端皆深層匯入其`src/`).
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
  - 連線關閉時移除其全部登記:以`connChange`所帶之在線`clientId`清單比對,不在清單內者即自表中移除(不修改`w-conver-ws`);非陣列參數忽略;待送項由R4之重送流程以`'disconnected'`逐筆回報後捨棄;
  - 主題之連線集合清空後,該主題之鍵一併刪除(不累積空項).
- 站點全集:`subscribe`、`unsubscribe`、`connChange`監聽(皆於`src/WRunqwsServer.mjs`),盤點:`git grep -nE "function (subscribe|unsubscribe)|'connChange'" -- src/WRunqwsServer.mjs`.
- 判準:已套.
- 測試:`test/api-sub-registry.test.mjs`(兩訂閱者取消順序、三訂閱者重複取消、重新訂閱、多主題、他主題不受影響、冪等、取消未訂閱、連線關閉後不收派送、重連不繼承、多主題關閉、反覆連線關閉、清空後可重用);`test/api-sub-registry-table.test.mjs`(清除後表內無殘留鍵).

### R3 `topic`須為非空字串,不合者回固定詞彙之`{ err }`,不查詢、不寫入、不登記、不回顯值

- 程式碼須長成:`pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`getQueueByTopic`、`delQueueByTopic`於進入各自處理前以`wsemi`之`isestr`檢查(只收原始字串且非空,不自寫等價函數);不合時回傳`{ err: 'invalid topic: must be a non-empty string' }`(固定詞彙,不含傳入值);不呼叫資料庫、不登記、不派送;合法字串(含`error`、`execute`、`__proto__`、`constructor`、含空白或`|`、純空白、任意長度、非英文)一律為一般主題.
- 站點全集:`FUNCS_WITH_TOPIC`(六個方法名),由`chkInput`統一套用;盤點:`git grep -nE "FUNCS_WITH_TOPIC|chkInput" -- src/WRunqwsServer.mjs`,並核對其成員等於R9站點表中「傳入之條件值含`topic`」之全部func.
- 判準:已套.
- 測試:`test/api-topic-validate.test.mjs`(14種無效形態 × 6個方法、整體輸入非物件、無值回顯、無資料庫呼叫、無錯誤事件、無效操作不影響既有訂閱、合法怪異主題);`test/api-input-validate.test.mjs`(`getQueueByTopic`之運算子物件);`test/api-mongo-input.test.mjs`(真實資料庫).

### R4 派送在寫入成功之後、於`.then/.catch`之外執行;單一連線失敗不影響他連線與回傳

- 程式碼須長成:
  - `pushQueue`、`modifyQueue`於寫入成功後(成功之判準見R11,以旗標記錄)才對訂閱該主題之每個`clientId`呼叫`wcs.pushTo(clientId, queue)`,載荷為`{ topic, id, input, output, state }`;回傳值於已寫入時恆為`'success'`;寫入失敗不派送且回`{ err }`;
  - 每個連線之傳送各自處置:`pushTo`之reject不得成為未處理之拒絕;容量類暫拒(`ERRS_CAPACITY`:`'server busy'`為本端外送數達上限,`'too many pending'`為對端組裝中訊息數或位元組達上限)者進該連線之待送佇列(先進先出),以`MS_BUSY_RETRY`毫秒起逐次加倍至`MS_BUSY_RETRY_MAX`之間隔重試,不丟棄、佇列內次序不變(暫拒前已送出者可能先到);其他reject經`error`事件回報`{ msg: 'can not deliver queue', err }`,其中`err`僅為`getDiagBriefErr`之安全摘要(不含主題、載荷);連線關閉後其待送項各經`pushTo`以`'disconnected'`回報後捨棄;
  - `error`事件之監聽器拋錯不影響派送與回傳(以`wsemi`之`evEmit`發出).
- 站點全集:`deliver`、`deliverTo`、`drain`、`reportDeliverError`與兩個派送呼叫點;盤點:`git grep -nE "deliver\(|deliverTo\(|drain\(|pushTo\(|can not deliver queue" -- src/WRunqwsServer.mjs`.
- 判準:已套.
- 測試:`test/api-deliver-isolation.test.mjs`(首位或末位連線拒絕、多連線同時失敗、非`Error`之拒絕值、恢復後正常、`error`監聽器拋錯、寫入失敗不派送、`modifyQueue`同、`server busy`與`too many pending`之待送與次序、關閉清除、多筆待重送時連線關閉各筆皆通報、無未處理之拒絕);`test/api-sub-registry.test.mjs`(載荷形狀、自己為訂閱者時先收到派送、無人訂閱不產生錯誤事件).

### R5 真實資料庫之端對端

- 程式碼須長成:真實`MongoDB`上,生產者與兩個消費者經真實用戶端完成訂閱、推送、派送、一方取消後只剩另一方收到、修改後落庫、無效主題回固定錯誤.
- 測試:`test/api-mongo-flow.test.mjs`(以`docker`起名稱前綴為`w-runq-ws-test-`之容器,測畢以`docker rm -f -v`移除並回驗;無`docker`時須明確失敗而非略過),由`test/tools/mongoFlowChild.mjs`於子行程執行真實用戶端.
- 判準:已套.

### R6 傳輸設定之轉傳:只轉傳傳輸相關鍵,本套件不另設傳輸預設

- 程式碼須長成:伺服端以`pick(opt, KEYS_TRANSPORT)`建`WConverwsServer`;`KEYS_TRANSPORT`含`port`、`host`、`heartbeatMs`、`verifyConn`與各上限鍵,並含已移除之`strSplitLength`、`maxPending`、`maxPayload`(使其照`w-conver-ws`之規則拋錯而非靜默忽略);資料庫鍵(`mongoUrl`、`mongoDb`、`mongoCl`)不轉傳;`port`、`host`之預設與無效值處置依`w-conver-ws`(`0`為系統配發、無效取`8080`、`host`預設`127.0.0.1`),本套件不改寫呼叫端之`opt`.
- 站點全集:`KEYS_TRANSPORT`與建構處;盤點:`git grep -nE "KEYS_TRANSPORT|new WConverwsServer" -- src/WRunqwsServer.mjs`.
- 判準:已套.`w-conver-ws`新增傳輸鍵時須同步本清單,否則使用端給了也不生效.
- 測試:`test/api-transport.test.mjs`(轉傳鍵全集、資料庫鍵不轉傳、`port`與`host`之處置、`verifyConn`放行與拒絕、已移除鍵拋錯).

### R7 用戶端只把`deliver`模式之推送入列,權杖只經`getToken`

- 程式碼須長成:用戶端監聽`serverPush(data, ctx)`,僅`ctx.mode`為`'deliver'`且資料帶`topic`者進內部佇列(伺服端使用者自行`pushAll`、`pushTo`之其他推送不得被當成任務);不寫入`opt.token`(新版用戶端給了即建構時拋錯),驗證需求由呼叫端給`opt.getToken`.
- 盤點:`git grep -nE "serverPush|opt\.token|getToken" -- src/WRunqwsClient.mjs`(`opt.token`僅得出現於文件說明).
- 判準:已套.
- 測試:`test/api-client.test.mjs`(真實伺服端往返、其他模式之推送不入列、權杖驗證通過與拒絕).

### R8 用戶端佇列函數之送出上限:同時至多16筆,超出依呼叫順序等候

- 程式碼須長成:十二個佇列函數一律經`send(func, input)`(`getQueueByMatches`、`delQueueByMatches`經`sendFind`檢查後呼叫`send`,見R9);`send`於呼叫當下深拷貝輸入,經`wsemi`之`queue`限同時送出`N_INFLIGHT`(16)筆,任務落定(含reject)後釋放名額;`wcc.execute`只在佇列處理器內呼叫一次.
- 為何是16:傳輸層對每條連線之請求名額預設64,超過即以`'too many pending'`拒絕;名額於伺服端收到回覆確認後才釋放,同批到達之新請求可能早於釋放,故上限取值須使伺服端名額不小於其2倍(伺服端調低`maxInflightPerConn`時不得小於32).
- 盤點:`git grep -nE "wcc\.execute\(" -- src/WRunqwsClient.mjs`預期1處;`git grep -nE "return send(Find)?\('" -- src/WRunqwsClient.mjs`預期12處(其中`sendFind`2處).
- 判準:已套.
- 測試:`test/api-client.test.mjs`之`併發呼叫`(500筆併發全數成功且依序寫入、名額32仍成功、同時送出至多16筆、關閉時在途與等候者全數以`closed`落定、輸入快照、遭拒亦釋放名額).

### R9 用戶端傳入之條件值只收原始值與白名單欄位;伺服端為檢查邊界,用戶端只另擋伺服端看不到之改寫

- 程式碼須長成:
  - `execute`於任何查詢、寫入與登記之前,以`chkInput(func, input)`一處檢查;不合者回固定詞彙之`{ err }`(不回顯值),不呼叫資料庫.
  - `FUNCS_WITH_ID`(`modifyQueue`、`getQueueByID`、`delQueueByID`):`id`須`isestr`(非空字串;純空白放行,只查無資料),否則`invalid id: must be a non-empty string`.
  - `FUNCS_WITH_IDS`(`getQueueByIDs`、`delQueueByIDs`):`ids`須`isarr`且每個元素`isestr`(純空白元素放行,只查無資料),否則`invalid ids: must be an array of non-empty strings`;空陣列為無作為(查詢回`[]`、刪除回`'success'`).
  - `FUNCS_WITH_FIND`(`getQueueByMatches`、`delQueueByMatches`):`find`以`chkFind`檢查:`isPlainObj`(否則`invalid find: must be a plain object`)→至少一鍵(否則`invalid find: must have at least one key`)→鍵在`FIND_KEYS`(否則`invalid find: keys must be queue fields`)→值為`isstr`、`isnbr`、`isbol`或`null`(否則`invalid find: values must be string, number, boolean or null`).
  - `FIND_KEYS`為`pushQueue`寫入之全部欄位:`topic`、`id`、`input`、`output`、`transData`、`timeStart`、`timeExp`、`timeTakeStart`、`timeTakeExp`、`state`;佇列新增欄位時須同步本清單.
  - `getQueueByMatches`之空物件亦拒收:`README`未承諾「空條件列全部」,從嚴(與刪除同一詞彙).
  - 用戶端只檢查伺服端看不到之改寫(2026-12-17):傳輸層以JSON序列化,`find`之某些內容到伺服端時已變成另一個條件.`getQueueByMatches`、`delQueueByMatches`經`sendFind`:先以原物件查形狀,再深拷貝一次取快照、以`chkFindWire`檢查快照,送出同一份;不合者`resolve`回`{ err }`(與伺服端拒收同通道同形狀),不送出.判準:
    - `find`為物件或函數而非一般物件(類別實例、`Object.create(物件)`、陣列、帶`toJSON`之函數等,原型上之屬性不送出)→`invalid find: must be a plain object`.形狀須看原物件:`lodash`之`cloneDeep`會把原型鏈取不到`constructor`者重置為一般物件.僅含自身屬性之類別實例雖可原樣送達,亦一併拒收(與伺服端「須為一般物件」同一要求);
    - 有Symbol鍵(不送出)→`invalid find: keys must be queue fields`;
    - 以與傳輸層相同之JSON序列化實測整個`find`(值與`find`自身之`toJSON`一併涵蓋):某鍵消失(值為`undefined`、函數、Symbol),或值原非`null`而送達為`null`(`NaN`、`±Infinity`、Invalid Date)→`invalid find: values must be string, finite number, boolean or null`.不得以單鍵包裝物件`{ [k]: v }`序列化(鍵名為`toJSON`時包裝物件本身被改寫而漏判);
    - 其餘(運算子、物件、陣列值、字串與數字等非物件之`find`)交伺服端檢查;`toJSON`拋錯或不可序列化者仍由傳輸層`reject`;有狀態之`toJSON`(兩次回不同值)不在保證範圍.
  - 不加用戶端檢查者(傳輸改寫後伺服端仍擋得住,或該值非條件):`topic`、`id`、`ids`(`undefined`移除、`NaN`與`±Infinity`轉`null`、陣列元素轉`null`,皆不合`isestr`);`pushQueue`之`input`、`option`與`modifyQueue`之`output`、`state`為寫入之資料而非條件.
- 站點全集(全部讀`id`、`ids`、`find`、`topic`之func):

  | func | 傳入之條件值 | 依據 |
  | --- | --- | --- |
  | `pushQueue`、`subTopic`、`unsubTopic` | `topic` | R3 |
  | `getQueueByTopic`、`delQueueByTopic` | `topic` | R3 |
  | `modifyQueue` | `topic`、`id` | R3、R9、R10 |
  | `getQueueByID`、`delQueueByID` | `id` | R9 |
  | `getQueueByIDs`、`delQueueByIDs` | `ids` | R9 |
  | `getQueueByMatches`、`delQueueByMatches` | `find` | R9 |

- 盤點(新增func或讀取傳入值處時,須先入上表與對應之`FUNCS_WITH_*`):
  - `git grep -nE "^\s*(else )?if \(func === '" -- src/WRunqwsServer.mjs`:預期12處(上表之12個func).
  - `git grep -nE "get\(_intput, '(topic|id|ids|find)'" -- src/WRunqwsServer.mjs`:預期12處——`chkInput`4處、`execute`開頭先於`chkInput`讀`topic`1處(只供過檢查後之分支使用)、上表func處理段7處;多出之讀取處須能歸入此三類.
  - `git grep -nE "worm\.(select|delAll|save)\(" -- src/WRunqwsServer.mjs`:預期10處,條件皆來自已檢查之值.
  - `git grep -nE "sendFind\(|chkFindWire\(" -- src/WRunqwsClient.mjs`:預期5行(兩個函數之宣告、`chkFindWire`之呼叫1、`sendFind`之呼叫2);新增帶條件物件之佇列函數時須走`sendFind`.
- 已知限制:直接以`w-conver-ws`用戶端呼叫者不受用戶端檢查保護;`null`命中欄位為`null`與缺欄之列;欄位內容為陣列者,等值條件命中「陣列含該值」之列;不可列舉之自有屬性不序列化,刻意不檢查(回應式框架之標記屬性如`__ob__`即不可列舉,拒收會誤傷合法輸入;有案釘住).`README.md`〈傳入值之檢查〉載明前三者.
- 判準:已套.
- 測試:`test/api-input-validate.test.mjs`(逐func × 無效形態、白名單外之鍵、`$`鍵、運算子值、巢狀值、陣列值、空陣列、全部白名單鍵、合法輸入行為不變);`test/api-client-find.test.mjs`(用戶端之改寫檢查:送出呼叫數0、合法值照送);`test/api-mongo-input.test.mjs`(真實資料庫之運算子不擴大命中).

### R10 `modifyQueue`以資料庫中之紀錄為準

- 程式碼須長成:
  - 先`select({ id })`取紀錄;讀取失敗回`{ err }`;無紀錄回`{ err: 'can not find id' }`;紀錄之`topic`與傳入之`topic`不同(含紀錄無`topic`)回`{ err: 'topic does not match id' }`;以上皆不寫入、不派送.
  - 寫入以`save({ id, output, state }, { autoInsert: false })`(不得新增無主題之列);結果`ok`不為1回`can not modify queue`(R11),其後`n`為0(讀取後被他方刪除)回`can not find id`(寫入有確認者,見R11),皆不派送.
  - 派送對象為紀錄之`topic`,載荷之`topic`、`input`取紀錄值,`output`、`state`取本次寫入值;用戶端傳入之`input`不寫入、不派送.
- 站點全集:`modifyQueue`處理段一處;盤點:`git grep -nE "autoInsert|row\.topic|ERR_NOT_FOUND|ERR_TOPIC_MISMATCH" -- src/WRunqwsServer.mjs`(預期10行,含常數宣告與一行註解).
- 已知限制:讀與寫之間不加鎖——他方於其間改動紀錄之`topic`或`input`(本套件之func不改此二欄,僅使用端直接改資料庫者)時,派送舊值;紀錄於寫入後、派送前被刪除時仍派送.
- 判準:已套.
- 測試:`test/api-input-validate.test.mjs`之`modifyQueue以資料庫中之紀錄為準`;`test/api-mongo-input.test.mjs`.

### R11 寫入類呼叫之結果須讀,未寫入者回固定詞彙之`{ err }`,不派送

- 程式碼須長成:`worm`之寫入呼叫`resolve`後先判結果,判為未寫入者回該站之固定詞彙(不轉發ORM之訊息),`pushQueue`、`modifyQueue`不派送(R4):

  | 站點 | 判為已寫入 | 否則之`err` |
  | --- | --- | --- |
  | `pushQueue`之`insert` | `ok === 1`且`nInserted === 1` | `can not push queue` |
  | `modifyQueue`之`save` | `[0].ok === 1`(先於`n === 0`之判定) | `can not modify queue` |
  | `delQueueByTopic`之`delAll` | `ok === 1` | `can not delete queue by topic` |
  | `delQueueByID`之`delAll` | `ok === 1` | `can not delete queue by id` |
  | `delQueueByIDs`之多個`delAll` | 每一個`ok === 1`;任一未成功即回錯,其餘`id`可能已刪(無交易) | `can not delete queue by ids` |
  | `delQueueByMatches`之`delAll` | `ok === 1` | `can not delete queue by matches` |

  無命中之刪除(`nDeleted`為0、`ok`為1)為成功.
  寫入不確認(`mongoUrl`之查詢參數`w`恰為`0`,鍵不分大小寫;旗標`bAck`為false)者,驅動不回報寫入結果(`nInserted`、`n`恆為0),此二數不列入判定(`ok`仍判),照成功處理並派送;據以判失敗會使已寫入者回錯而不派送.寫入確認等級只能由`mongoUrl`給(ORM以`new MongoClient(url)`建立).
- 依`w-orm-mongodb`1.2.80(`node_modules/w-orm-mongodb/src/WOrmMongodb.mjs`):`insert`回`{ n, nInserted, ok: 1 }`,唯一索引衝突者略過該筆、`nInserted`減少而不reject(約第964～1011行;1.2.88起只有主鍵已存在者略過,其他唯一索引衝突改為reject),其他錯誤reject(約第1041行);`save`回與輸入等長之逐筆陣列`{ n, nInserted, nModified, ok, err? }`,本筆不合格(NUL、孤立代理字元)或`updateOne`失敗者`ok`為0而不reject(約第1286～1296、1369～1385行),整批性錯誤reject(約第1534行);`delAll`回`{ n, nDeleted, ok: 1 }`,失敗一律reject(約第1756～1796行,無逐筆失敗形態).升版時須重核.
- ORM以reject回報之失敗仍回`{ err: 其訊息 }`,唯`pushQueue`之`insert`以`code === 11000`(唯一索引衝突,即未插入)reject者回`can not push queue`:`w-orm-mongodb`1.2.87以前該情形為`nInserted`減少而不reject,其後改為reject,兩種皆須得相同結果;其訊息含索引名與鍵值,不轉發.
- 站點全集盤點:`git grep -nE "worm\.(insert|save|delAll)\(" -- src/WRunqwsServer.mjs`:預期6處(`insert`1、`save`1、`delAll`4);新增寫入呼叫須入上表.`git grep -nE "ERR_(PUSH|MODIFY|DEL_)" -- src/WRunqwsServer.mjs`:預期13行(宣告6、使用7).`git grep -nE "\bbAck\b" -- src/WRunqwsServer.mjs`:預期4行(註解1、宣告1、`pushQueue`與`modifyQueue`各1).
- 判準:已套.
- 測試:`test/api-write-result.test.mjs`(假資料庫之各站未寫入結果、部分失敗、無命中仍成功、`mongoUrl`之`w`各寫法);`test/api-mongo-input.test.mjs`(真實資料庫:`output`含NUL鍵、`topic`唯一索引衝突、`w=0`下照寫入照派送).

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
| `test/api-input-validate.test.mjs` | R3(查詢類)、R9、R10(假資料庫) |
| `test/api-client-find.test.mjs` | R9(用戶端之傳輸改寫檢查) |
| `test/api-write-result.test.mjs` | R11(假資料庫) |
| `test/api-mongo-input.test.mjs` | R3、R9、R10、R11(真實資料庫,`docker`容器名稱前綴`w-runq-ws-test-`) |
| `test/tools/fakeWorm.mjs`、`fakeDbHook.mjs` | 記憶體內之資料庫替身,以模組解析掛鉤於匯入時換掉`w-orm-mongodb`;`save`支援`autoInsert: false`,`beforeSave`掛鉤重現讀寫之間被刪除,`resultNext`注入「resolve但未寫入」之結果;環境變數`RQ_SERVER_SRC`可指定另一份伺服端原始碼(用於修前紅之驗證) |
| `test/tools/serverHarness.mjs`、`rawClient.mjs` | 起真實`w-conver-ws`伺服端(系統配發埠)與原始用戶端 |
| `test/tools/spyConverwsServer.mjs` | `w-conver-ws`伺服端之假物件(經解析掛鉤取代),只記建構參數,不監聽埠;推送呼叫之觀察由`test/tools/serverHarness.mjs`之`spyPushTo`負責 |
| `test/tools/mongoContainer.mjs`、`mongoFlowChild.mjs` | R5之容器與子行程 |

執行:全套`npm test`(`mocha --parallel`);單檔以`mocha`直接指定該檔並帶`--timeout 180000`.

## 破壞性變更紀錄

- 2026-12-15:`topic`非空字串檢查(R3)、主題不再與伺服端事件共用命名空間(R1)、取消訂閱與連線關閉之語意(R2)、派送移至寫入之後且失敗隔離(R4);細節見`README.md`〈Breaking changes〉.
- 2026-12-17:收窄傳入之查詢、刪除、修改條件(R3擴至`getQueueByTopic`、R9、R10):運算子與物件值、空條件、白名單外之鍵、非字串`id`與非陣列`ids`一律拒收;`modifyQueue`不再新增不存在之`id`,派送之主題與`input`取紀錄值;對照表見`README.md`〈Breaking changes〉.
- 2026-12-17:用戶端於送出前拒收傳輸層會改寫成放寬條件之`find`(R9,原「用戶端不另加檢查」改為「只檢查伺服端看不到之改寫」);寫入結果未寫入者改回固定詞彙之`{ err }`且不派送(R11,原回`'success'`並派送).
- 2026-12-16:改接`w-conver-ws`新版傳輸(協定2),兩端須同時升級;事件、方法與選項之改名、預設只綁`127.0.0.1`、用戶端佇列函數於傳輸失敗時reject、實際連線網址不再附加`/?token=*`(R6、R7、R8);對照表與稽核指令見`README.md`〈Breaking changes〉.
