package com.ecer.kafka.connect.oracle;

import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.BEFORE_DATA_ROW_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.COMMITSCN_POSITION_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.COMMIT_SCN_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.CSF_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.DATA_ROW_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.DOT;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.LOG_MINER_OFFSET_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.OPERATION_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.POSITION_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.ROWID_POSITION_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.ROW_ID_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.SCN_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.SEG_OWNER_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.SQL_REDO_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.TABLE_NAME_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.TEMPORARY_TABLE;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.TIMESTAMP_FIELD;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.ORA_DESUPPORT_CM_VERSION;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.OPERATION_DDL;
import static com.ecer.kafka.connect.oracle.OracleConnectorSchema.DDL_TOPIC_POSTFIX;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import com.ecer.kafka.connect.oracle.models.Data;
import com.ecer.kafka.connect.oracle.models.DataSchemaStruct;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import net.sf.jsqlparser.JSQLParserException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 *  
 * @author Erdem Cer (erdemcer@gmail.com)
 */

public class OracleSourceTask extends SourceTask {
  static final Logger log = LoggerFactory.getLogger(OracleSourceTask.class);
  private String dbName;  
  private Long streamOffsetScn;
  private Long streamOffsetCommitScn;
  private String streamOffsetRowId;  
  private Long streamOffsetCtrl;
  private String topic=null;  
  public OracleSourceConnectorConfig config;
  private OracleSourceConnectorUtils utils;
  private static Connection dbConn;
  String logMinerOptions=OracleConnectorSQL.LOGMINER_START_OPTIONS;
  String logMinerOptionsDeSupportCM=OracleConnectorSQL.LOGMINER_START_OPTIONS_DESUPPORT_CM;
  String logMinerStartScr=OracleConnectorSQL.START_LOGMINER_CMD;
  CallableStatement logMinerStartStmt=null;
  CallableStatement logMinerStopStmt = null;
  String logMinerSelectSql;
  static PreparedStatement logMinerSelect;
  PreparedStatement currentSCNStmt;
  ResultSet logMinerData;
  ResultSet currentScnResultSet;  
  private boolean closed=false;
  Boolean parseDmlData;
  static int ix=0;
  boolean skipRecord=true;
  private DataSchemaStruct dataSchemaStruct;
  Boolean oraDeSupportCM=false;
  BlockingQueue<SourceRecord> sourceRecordMq = new LinkedBlockingQueue<>();    
  LogMinerThread tLogMiner;
  ExecutorService executor = Executors.newFixedThreadPool(1);
   
  @Override
  public String version() {
    return VersionUtil.getVersion();
  }

  public static Connection getThreadConnection(){
    return dbConn;
  }

  public static void closeDbConn() throws SQLException{
    logMinerSelect.cancel();
    dbConn.close();
  }

  /**
   * Resolve mining start position automatically (Debezium / Qlik / OGG style).
   * Priority:
   * 1) reset.offset=true → current DB SCN (explicit re-baseline)
   * 2) start.scn set → that SCN (manual recovery only)
   * 3) Kafka Connect stored offset → resume
   * 4) else → current DB SCN (first start; no manual SCN required)
   */
  private void resolveStartPosition(String startSCN) throws SQLException {
    streamOffsetScn = 0L;
    streamOffsetCommitScn = 0L;
    streamOffsetRowId = "";
    skipRecord = false;
    String resolution = "current-scn";

    Map<String, Object> offset = context.offsetStorageReader()
        .offset(Collections.singletonMap(LOG_MINER_OFFSET_FIELD, dbName));

    Long storedScn = null;
    Long storedCommitScn = null;
    String storedRowId = "";
    if (offset != null) {
      Object lastRecordedOffset = offset.get(POSITION_FIELD);
      Object commitScnPositionObject = offset.get(COMMITSCN_POSITION_FIELD);
      Object rowIdPositionObject = offset.get(ROWID_POSITION_FIELD);
      if (lastRecordedOffset != null) {
        storedScn = Long.parseLong(String.valueOf(lastRecordedOffset));
      }
      if (commitScnPositionObject != null) {
        storedCommitScn = Long.parseLong(String.valueOf(commitScnPositionObject));
      }
      if (rowIdPositionObject != null) {
        storedRowId = (String) rowIdPositionObject;
      }
      log.info("Stored Connect offset scn:{}, commitscn:{}, rowid:{}", storedScn, storedCommitScn, storedRowId);
    } else {
      log.info("No stored Connect offset for partition {}", dbName);
    }

    if (config.getResetOffset()) {
      streamOffsetScn = OracleSqlUtils.getCurrentScn(dbConn);
      streamOffsetCommitScn = 0L;
      streamOffsetRowId = "";
      skipRecord = false;
      resolution = "reset.offset→current-scn";
      log.info("reset.offset=true: starting from current DB SCN {}", streamOffsetScn);
    } else if (startSCN != null && !startSCN.trim().equals("")) {
      streamOffsetScn = Long.parseLong(startSCN.trim());
      streamOffsetCommitScn = 0L;
      streamOffsetRowId = "";
      skipRecord = false;
      resolution = "start.scn";
      log.info("Using explicit start.scn override {}", streamOffsetScn);
    } else if (storedScn != null && storedScn > 0L) {
      streamOffsetScn = storedScn;
      streamOffsetCommitScn = storedCommitScn != null ? storedCommitScn : 0L;
      streamOffsetRowId = storedRowId != null ? storedRowId : "";
      if (oraDeSupportCM) {
        // 19c+ path mines by scn>?; commit SCN is the safe high-water published offset
        if (streamOffsetCommitScn != null && streamOffsetCommitScn > 0L) {
          streamOffsetScn = streamOffsetCommitScn;
        }
        skipRecord = false;
      } else {
        skipRecord = true;
      }
      resolution = "stored-offset";
      log.info("Resuming from stored offset scn:{}, commitscn:{}, rowid:{}",
          streamOffsetScn, streamOffsetCommitScn, streamOffsetRowId);
    } else {
      streamOffsetScn = OracleSqlUtils.getCurrentScn(dbConn);
      streamOffsetCommitScn = 0L;
      streamOffsetRowId = "";
      skipRecord = false;
      resolution = "first-start→current-scn";
      log.info("First start (no offset): automatically using current DB SCN {}", streamOffsetScn);
    }

    streamOffsetScn = OracleSqlUtils.validateResumeScn(dbConn, streamOffsetScn, config.getScnFallbackToEarliest());

    if (!oraDeSupportCM && skipRecord && streamOffsetScn != null && streamOffsetScn > 0L) {
      streamOffsetCtrl = streamOffsetScn;
      PreparedStatement lastScnFirstPosPs = dbConn.prepareCall(OracleConnectorSQL.LASTSCN_STARTPOS);
      lastScnFirstPosPs.setLong(1, streamOffsetScn);
      lastScnFirstPosPs.setLong(2, streamOffsetScn);
      ResultSet lastScnFirstPosRSet = lastScnFirstPosPs.executeQuery();
      while (lastScnFirstPosRSet.next()) {
        streamOffsetScn = lastScnFirstPosRSet.getLong("FIRST_CHANGE#");
      }
      lastScnFirstPosRSet.close();
      lastScnFirstPosPs.close();
      log.info("CONTINUOUS_MINE path: aligned start to log FIRST_CHANGE# {}", streamOffsetScn);
    }

    log.info("SCN resolution={}, startScn={}, commitScn={}, rowId={}, skipUntilOffset={}",
        resolution, streamOffsetScn, streamOffsetCommitScn, streamOffsetRowId, skipRecord);
  }

  
  @Override
  public void start(Map<String, String> map) {
    //TODO: Do things here that are required to start your task. This could be open a connection to a database, etc.
    config=new OracleSourceConnectorConfig(map);    
    topic=config.getTopic();
    dbName=config.getDbNameAlias();
    parseDmlData=config.getParseDmlData();
    String startSCN = config.getStartScn();
    log.info("Oracle Kafka Connector is starting on {}",config.getDbNameAlias());
    try {      
      dbConn = new OracleConnection().connect(config);
      utils = new OracleSourceConnectorUtils(dbConn, config);
      int dbVersion = utils.getDbVersion();
      log.info("Connected to database version {}",dbVersion);
      logMinerSelectSql = utils.getLogMinerSelectSql();

      log.info("Starting LogMiner Session");
      if (dbVersion>=ORA_DESUPPORT_CM_VERSION){
        log.info("Db Version is {} and CONTINOUS_MINE is desupported",dbVersion);
        oraDeSupportCM=true;
        logMinerSelectSql = utils.getLogMinerSelectSqlDeSupportCM();
        // Use STARTSCN+ENDSCN windowed mining (Debezium-style) when CONTINUOUS_MINE is gone
        logMinerStartScr = OracleConnectorSQL.START_LOGMINER_CMD_WITH_END + logMinerOptionsDeSupportCM + ") \n; end;";
      } else {
        logMinerStartScr = logMinerStartScr + logMinerOptions + ") \n; end;";
      }
      logMinerStartStmt=dbConn.prepareCall(logMinerStartScr);

      resolveStartPosition(startSCN);

      log.info("Commit SCN : "+streamOffsetCommitScn);
      log.info(String.format("Log Miner will start at new position SCN : %s with fetch size : %s", streamOffsetScn,config.getDbFetchSize()));
      if (!oraDeSupportCM){
      logMinerStartStmt.setLong(1, streamOffsetScn);
      logMinerStartStmt.execute();      
      logMinerSelect=dbConn.prepareCall(logMinerSelectSql);
      logMinerSelect.setFetchSize(config.getDbFetchSize());
      logMinerSelect.setLong(1, streamOffsetCommitScn);
      logMinerData=logMinerSelect.executeQuery();
      log.info("Logminer started successfully");
      }else{
        tLogMiner = new LogMinerThread(
            sourceRecordMq,
            dbConn,
            streamOffsetScn,
            streamOffsetCommitScn,
            streamOffsetRowId,
            logMinerStartStmt,
            logMinerSelectSql,
            config.getDbFetchSize(),
            topic,
            dbName,
            utils,
            config.getLogMiningSleepMs(),
            config.getLogMiningBatchSizeScn());
        executor.submit(tLogMiner);
        
        Runtime.getRuntime().addShutdownHook(new Thread(){
          @Override
          public void run(){
            tLogMiner.shutDown();
            executor.shutdown();
            try {              
              log.info("Waiting for logminer thread to shut down,exiting cleanly");
              if (executor.awaitTermination(20000, TimeUnit.MILLISECONDS)) {                
              }
            } catch (Exception e) {
              log.error(e.getMessage());
            }
          }
        });
      }
    }catch(SQLException e){
      throw new ConnectException("Error at database tier, Please check : "+e.toString());
    }
  }    

  @Override
  public List<SourceRecord> poll() throws InterruptedException {
    //TODO: Create SourceRecord objects that will be sent the kafka cluster. 
    String sqlX="";
    try {
      ArrayList<SourceRecord> records = new ArrayList<>();
      if (!oraDeSupportCM){
        while(!this.closed && logMinerData.next()){
          if (log.isDebugEnabled()) {
            logRawMinerData();
          }
          Long scn=logMinerData.getLong(SCN_FIELD);
          Long commitScn=logMinerData.getLong(COMMIT_SCN_FIELD);
          String rowId=logMinerData.getString(ROW_ID_FIELD);
          boolean contSF = logMinerData.getBoolean(CSF_FIELD);
          if (skipRecord){
            if ((scn.equals(streamOffsetCtrl))&&(commitScn.equals(streamOffsetCommitScn))&&(rowId.equals(streamOffsetRowId))&&(!contSF)){
              skipRecord=false;
            }
            log.info("Skipping data with scn :{} Commit Scn :{} Rowid :{}",scn,commitScn,rowId);
            continue;
          }
          //log.info("Data :"+scn+" Commit Scn :"+commitScn);

          ix++;
      
          //String containerId = logMinerData.getString(SRC_CON_ID_FIELD);
          //log.info("logminer event from container {}", containerId);
          String segOwner = logMinerData.getString(SEG_OWNER_FIELD); 
          String segName = logMinerData.getString(TABLE_NAME_FIELD);
          String sqlRedo = logMinerData.getString(SQL_REDO_FIELD);
          String operation = logMinerData.getString(OPERATION_FIELD);
          if (sqlRedo.contains(TEMPORARY_TABLE)) continue;
          if (operation.equals(OPERATION_DDL) && (logMinerData.getString("INFO").startsWith("INTERNAL DDL"))) continue;
          while(contSF){
            logMinerData.next();
            sqlRedo +=  logMinerData.getString(SQL_REDO_FIELD);
            contSF = logMinerData.getBoolean(CSF_FIELD);
          } 
          sqlX=sqlRedo;        
          Timestamp timeStamp=logMinerData.getTimestamp(TIMESTAMP_FIELD);

          Data row = new Data(scn, segOwner, segName, sqlRedo,timeStamp,operation);
          topic = config.getTopic().equals("") ? (config.getDbNameAlias()+DOT+row.getSegOwner()+DOT+(operation.equals(OPERATION_DDL) ? DDL_TOPIC_POSTFIX : segName)).toUpperCase() : topic;
          //log.info(String.format("Fetched %s rows from database %s ",ix,config.getDbNameAlias())+" "+row.getTimeStamp()+" "+row.getSegName()+" "+row.getScn()+" "+commitScn);
          if (ix % 100 == 0) log.info(String.format("Fetched %s rows from database %s ",ix,config.getDbNameAlias())+" "+row.getTimeStamp());
          dataSchemaStruct = utils.createDataSchema(segOwner, segName, sqlRedo,operation); 
          if (operation.equals(OPERATION_DDL)) row.setSegName(DDL_TOPIC_POSTFIX);     
          /**
           * Issue 68
           * 
           * Addition of DML types to target to allow only replication of certain DML operations.
           */
          if (
        		  config.getDMLTypes() == null 
        		  || config.getDMLTypes().equals("") 
        		  || Arrays.asList(config.getDMLTypes().toUpperCase().split(",")).contains(operation)) {
        	  records.add(new SourceRecord(sourcePartition(), sourceOffset(scn,commitScn,rowId), topic,  dataSchemaStruct.getDmlRowSchema(), setValueV2(row,dataSchemaStruct)));
        	  streamOffsetScn=scn;        	  
          }                          

          return records;
        }
      }else{
        
        records.add(sourceRecordMq.take());
        return records;
      }      
      log.info("Logminer stoppped successfully");       
    } catch (SQLException e){
      log.error("SQL error during poll",e );
    }catch(JSQLParserException e){
      log.error("SQL parser error during poll ", e);
    }
    catch(Exception e){
      log.error("Error during poll on topic {} SQL :{}", topic, sqlX, e);
    }
    return null;
    
  }

  @Override
  public void stop() {
    log.info("Stop called for logminer");
    this.closed=true;
    try {
      if (oraDeSupportCM && tLogMiner != null) {
        tLogMiner.shutDown();
        executor.shutdownNow();
      }
      if (logMinerSelect != null) {
        log.info("Logminer session cancel");
        logMinerSelect.cancel();
      }
      if (dbConn != null) {
        try {
          OracleSqlUtils.executeCallableStmt(dbConn, OracleConnectorSQL.STOP_LOGMINER_CMD);
        } catch (SQLException e) {
          log.warn("END_LOGMNR during stop: {}", e.getMessage());
        }
        log.info("Closing database connection.Last SCN : {}",streamOffsetScn);
        if (logMinerSelect != null) {
          logMinerSelect.close();
        }
        if (logMinerStartStmt != null) {
          logMinerStartStmt.close();
        }
        dbConn.close();
      }
    } catch (SQLException e) {log.error(e.getMessage());}


  }

  private Struct setValueV2(Data row,DataSchemaStruct dataSchemaStruct) {    
    Struct valueStruct = new Struct(dataSchemaStruct.getDmlRowSchema())
              .put(SCN_FIELD, row.getScn())
              .put(SEG_OWNER_FIELD, row.getSegOwner())
              .put(TABLE_NAME_FIELD, row.getSegName())
              .put(TIMESTAMP_FIELD, row.getTimeStamp())
              .put(SQL_REDO_FIELD, row.getSqlRedo())
              .put(OPERATION_FIELD, row.getOperation())
              .put(DATA_ROW_FIELD, dataSchemaStruct.getDataStruct())
              .put(BEFORE_DATA_ROW_FIELD, dataSchemaStruct.getBeforeDataStruct());
    return valueStruct;
    
  }  

  private Map<String,String> sourcePartition(){
    return Collections.singletonMap(LOG_MINER_OFFSET_FIELD, dbName);
  }

  private Map<String,String> sourceOffset(Long scnPosition,Long commitScnPosition,String rowId){
    //return Collections.singletonMap(POSITION_FIELD, scnPosition);
    Map<String,String> offSet = new HashMap<String,String>();
    offSet.put(POSITION_FIELD, scnPosition.toString());
    offSet.put(COMMITSCN_POSITION_FIELD, commitScnPosition.toString());
    offSet.put(ROWID_POSITION_FIELD, rowId);
    return offSet;
  }

  private void logRawMinerData() throws SQLException {
	  if (log.isDebugEnabled()) {
		  StringBuffer b = new StringBuffer();
		  for (int i = 1; i < logMinerData.getMetaData().getColumnCount(); i++) {
			  String columnName = logMinerData.getMetaData().getColumnName(i);
			  Object columnValue = logMinerData.getObject(i);
			  b.append("[" + columnName + "=" + (columnValue == null ? "NULL" : columnValue.toString()) + "]");
		  }
		  log.debug(b.toString());
	  }
  }
}
