package com.ecer.kafka.connect.oracle;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.ListIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OracleSqlUtils {

    static final Logger log = LoggerFactory.getLogger(OracleSqlUtils.class);    

    public OracleSqlUtils(){
        
    }

    /**
     * Always (re)register log files covering {@code currScn} and return whether any were added.
     * Without CONTINUOUS_MINE, LogMiner freezes redo content at START_LOGMNR time; callers must
     * re-ADD + re-START every mining cycle to see new redo in the CURRENT log (Debezium-style).
     */
    public static Boolean getLogFilesV2(Connection conn,Long currScn) throws SQLException{        
        return registerLogFiles(conn, currScn, true);
    }

    /**
     * @param forceRefresh when true, always DBMS_LOGMNR.NEW/ADDFILE even if the file list
     *                     matches v$logmnr_logs (required for real-time mining on 19c+)
     */
    public static Boolean registerLogFiles(Connection conn, Long currScn, boolean forceRefresh) throws SQLException {
        int i = 0;
        String option;
        List <String> logFilesBase = new ArrayList<String>();
        List <String> logFilesLogmnr = new ArrayList<String>();
        String sqlBase = OracleConnectorSQL.LOGMINER_LOG_FILES_LOG$;
        sqlBase = sqlBase.replace(":vcurrscn",currScn.toString());
        PreparedStatement ps = conn.prepareCall(sqlBase);
        log.info("################################# Scanning Log Files for SCN :{}",currScn);
        ResultSet rs = ps.executeQuery();
        while (rs.next()){
            log.info("Base log files {}",rs.getString("NAME"));
            logFilesBase.add(rs.getString("NAME"));
        }
        rs.close();
        ps.close();

        ps = conn.prepareCall(OracleConnectorSQL.LOGMINER_LOG_FILES_LOGMNR$);
        rs = ps.executeQuery();
        while (rs.next()){
            log.info("logmnr_logs log files {}",rs.getString("NAME"));
            logFilesLogmnr.add(rs.getString("NAME"));
        }
        rs.close();
        ps.close();

        boolean needsReload = forceRefresh || !logFilesBase.equals(logFilesLogmnr);
        if (needsReload){
            ListIterator<String> iterator = logFilesBase.listIterator();
            while (iterator.hasNext()){
                String logFile = iterator.next();                
                log.info("Log file will be mined {}",logFile);
                if (i==0){
                    option = "DBMS_LOGMNR.NEW";
                    i++;
                }else {
                    option = "DBMS_LOGMNR.ADDFILE";
                }            
                executeCallableStmt(conn, OracleConnectorSQL.LOGMINER_ADD_LOGFILE.replace(":logfilename",logFile).replace(":option", option));                
            }
        } else {
            log.info("Log file list unchanged; skipping ADD_LOGFILE");
        }
        log.info("#################################");
        return i>0 ? true : false;        
    }

    public static Boolean getLogFiles(Connection conn,String sql,Long currScn) throws SQLException{        
        int i = 0;
        String option;
        List<String> logFiles=null;
        String pSql = sql.replace(":vcurrscn",currScn.toString());        
        PreparedStatement ps = conn.prepareCall(pSql);
        log.info(pSql);
        log.info("################################# Scanning Log Files for SCN :{}",currScn);
        ResultSet rs = ps.executeQuery();
        while (rs.next()){
            logFiles = Arrays.asList(rs.getString("NAME").split(" "));
        }
        if (logFiles != null){
            ListIterator<String> iterator = logFiles.listIterator();
            while (iterator.hasNext()){
                String logFile = iterator.next();
                log.info("Log file will be mined {}",logFile);
                if (i==0){
                    option = "DBMS_LOGMNR.NEW";
                    i++;
                }else {
                    option = "DBMS_LOGMNR.ADDFILE";
                }            
                executeCallableStmt(conn, OracleConnectorSQL.LOGMINER_ADD_LOGFILE.replace(":logfilename",logFile).replace(":option", option));
            }
        }

        log.info("#################################");
        rs.close();
        ps.close();

        return i>0 ? true : false;
    }
    
    public static void executeCallableStmt(Connection conn,String sql) throws SQLException{        
        CallableStatement s = conn.prepareCall(sql);
        s.execute();
        s.close();
    }

    public static Long getCurrentScn(Connection conn) throws SQLException{
        Long currentScn=0L;
        PreparedStatement ps = conn.prepareCall(OracleConnectorSQL.CURRENT_DB_SCN_SQL);
        ResultSet rs = ps.executeQuery();
        while (rs.next()){
            currentScn = rs.getLong("CURRENT_SCN");
        }
        rs.close();
        ps.close();
        return currentScn;
    }

    public static Long getEarliestAvailableScn(Connection conn) throws SQLException {
        Long earliest = 0L;
        PreparedStatement ps = conn.prepareCall(OracleConnectorSQL.EARLIEST_AVAILABLE_SCN_SQL);
        ResultSet rs = ps.executeQuery();
        while (rs.next()) {
            earliest = rs.getLong("EARLIEST_SCN");
        }
        rs.close();
        ps.close();
        return earliest;
    }

    /**
     * Ensure resume SCN is still present in available redo/archive logs.
     * @return validated SCN (unchanged if available; earliest available if resume SCN is too old and allowFallback)
     */
    public static Long validateResumeScn(Connection conn, Long resumeScn, boolean allowFallback) throws SQLException {
        if (resumeScn == null || resumeScn <= 0L) {
            return getCurrentScn(conn);
        }
        Long earliest = getEarliestAvailableScn(conn);
        if (earliest != null && earliest > 0L && resumeScn < earliest) {
            if (allowFallback) {
                log.warn("Resume SCN {} is older than earliest available log SCN {}. Falling back to earliest available SCN.",
                        resumeScn, earliest);
                return earliest;
            }
            throw new SQLException(String.format(
                    "Resume SCN %s is no longer available in redo/archive logs (earliest=%s). "
                    + "Restore archive logs or set reset.offset=true / start.scn to a valid SCN.",
                    resumeScn, earliest));
        }
        return resumeScn;
    }
    
}
