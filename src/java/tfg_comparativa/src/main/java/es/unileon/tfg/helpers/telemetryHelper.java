package es.unileon.tfg.helpers;

import java.util.concurrent.TimeUnit;

import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;

public class telemetryHelper {
    
    private OkHttpClient client;
    private HttpUrl url;
    

    private telemetryHelper(String host, int port){
        url= new HttpUrl.Builder().scheme("http").host(host).port(port).addPathSegment("/api/v3/write_lp").build();
        client= new OkHttpClient.Builder().callTimeout(5, TimeUnit.SECONDS ).build();
    }

    public void insertData(){
        //TODO VERIFICAR QUE DATA QUIERO SUBIR
        //TODO VERIFICAR INTERVALOS
    }



}
