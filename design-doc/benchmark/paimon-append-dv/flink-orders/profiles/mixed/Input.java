// SPDX-License-Identifier: Apache-2.0
import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.SplittableRandom;

/** Sequential initial inserts, followed by uniform updates without replacement per batch. */
final class Input {
    static final int KEYS = 819200;
    static final int BASE = 20;
    static final int WARM = BASE + 24 - 1;
    static final int ROUNDS = 384;
    static final int FIELDS = 256;
    static final int BATCH = 1024;

    private static final long DAY = 86400000L;
    private static final long START = 1767225600000L;
    private static final String[] HEADER = {
        "id", "row_version", "buyer_id", "seller_id", "product_id", "sku_id", "category_id", "brand_id",
        "province_id", "city_id", "channel", "device", "member_tier", "pay_method", "warehouse_id", "carrier",
        "quantity", "unit_price", "gross", "discount", "freight", "net", "promotion_id", "created_at_ms",
        "status", "paid_at_ms", "shipped_at_ms", "delivered_at_ms", "refund", "tracking_no", "updated_at_ms", "revision"
    };
    private static final String[] ENTITY = {"buyer", "seller", "sku", "category"};
    private static final int[] ENTITY_ID = {2,3,5,6};
    private static final int[] DAYS = {1,7,14,30};
    private static final String[] METRIC = {"views","orders","paid","refunded","units","gross","discount","freight","refunded_amount","net","avg_paid"};
    private static final int[] PRICE = {990,1290,1990,2490,2990,3990,4990,5990,6900,7990,9900,12900,14900,19900,29900,39900,59900,89900};
    private static final long[][] state = new long[KEYS][];

    static int count(int window) {
        return window < BASE ? KEYS / BASE : BATCH;
    }

    public static void main(String[] args) throws Exception {
        try (java.io.PrintWriter schema=new java.io.PrintWriter("schema.csv","UTF-8")) {
            schema.println("column,name,type");
            for (int i=0;i<FIELDS;i++) {
                String type=i>=STRINGS?"STRING":decimal(i)?"\"DECIMAL(18,2)\"":"BIGINT";
                schema.println(i+","+name(i)+","+type);
            }
        }
        int[] keys = new int[KEYS];
        SplittableRandom random = new SplittableRandom(20261230);
        try (DataOutputStream out = new DataOutputStream(
                new BufferedOutputStream(new FileOutputStream(args[0]), 1 << 20))) {
            for (int i = 0; i < KEYS; i++) {
                keys[i] = i;
                row(out, i, 0L);
            }
            long version = 0;
            for (int w = BASE; w <= WARM + ROUNDS; w++) {
                for (int i = 0; i < BATCH; i++) {
                    int j = random.nextInt(i, KEYS);
                    int id = keys[j];
                    keys[j] = keys[i];
                    keys[i] = id;
                    row(out, id, ++version);
                }
            }
        }
    }
    private static void row(DataOutputStream out, int key, long version) throws Exception {
        if (version == 0) {
            state[key] = create(key);
        } else {
            advance(state[key], version);
        }
        emit(out, state[key]);
    }

    private static long[] create(int id) {
        SplittableRandom random=new SplittableRandom(730101L+id);
        long[] r=new long[32];
        r[0]=id;
        r[2]=100000L+random.nextInt(40000);
        r[4]=1+(long)(Math.pow(random.nextDouble(),2.4)*12000);
        r[5]=r[4]*8+random.nextInt(4);
        SplittableRandom product=new SplittableRandom(700000L+r[4]);
        r[3]=1+(long)(Math.pow(product.nextDouble(),1.8)*1500);
        r[6]=1+product.nextInt(96);
        r[7]=1+product.nextInt(500);
        SplittableRandom buyer=new SplittableRandom(310000L+r[2]);
        r[8]=1+buyer.nextInt(31); r[9]=r[8]*100+1+buyer.nextInt(10);
        r[10]=random.nextInt(100)<65?0:1+random.nextInt(4);
        r[11]=r[10]==0?random.nextInt(2):random.nextInt(3);
        r[12]=(long)(Math.pow(buyer.nextDouble(),2.5)*5);
        r[14]=1+(r[3]*13+r[8])%64;
        r[16]=random.nextInt(100)<76?1:2+random.nextInt(4);
        r[17]=PRICE[product.nextInt(PRICE.length)];
        r[18]=r[16]*r[17];
        r[22]=random.nextInt(100)<32?1+random.nextInt(90):0;
        r[19]=r[22]==0?0:r[18]*(1+r[22]%4)/20;
        r[20]=r[18]>=9900?0:600;
        r[21]=r[18]-r[19]+r[20];
        r[23]=START-3*DAY+random.nextLong(2*DAY);
        r[30]=r[23];
        int stage=random.nextInt(4);
        for(int step=1;step<=stage;step++) {
            move(r,step,r[23]+(step==1?60000:step==2?1800000:21600000));
        }
        return r;
    }
    private static void move(long[] r,int stage,long time) {
        r[24]=stage; r[30]=time;
        if(stage==1) {r[13]=1+r[2]%4;r[25]=time;}
        if(stage==3) {r[15]=1+r[14]%6;r[26]=time;r[29]=860000000000L+r[0];}
        if(stage==4) {r[27]=time;}
        if(stage==5) {r[28]=r[21];}
    }
    private static void advance(long[] r,long version) {
        r[1]=version; r[31]++;
        long time=START+version*1000;
        if(r[24]<4) {move(r,(int)r[24]+1,time);}
        else if(r[24]==4 && r[0]%12==0) {move(r,5,time);}
        else {r[30]=time;}
    }
    static final int STRINGS = 208;
    static final int SLOT = 32;
    static final int ROW_BYTES = STRINGS * 8 + (FIELDS - STRINGS) * SLOT;
    private static final String[] TEXT = {
        "platform_order_id", "merchant_order_id", "line_id", "external_buyer", "buyer_device", "session_id",
        "request_id", "checkout_id", "cart_id", "address_token", "recipient_token", "payment_id",
        "payment_ref", "pick_ticket", "shipment_id", "shipment_label", "refund_ref", "order_status",
        "buyer_segment", "seller_code", "store_title", "product_code", "sku_code", "item_title",
        "variant", "brand", "category", "region", "city", "route", "warehouse_code", "delivery_vendor",
        "source_channel", "client_os", "payment_channel", "discount_code", "currency", "fulfillment_mode",
        "referrer", "campaign", "ad_creative", "click_id", "loyalty_account", "lineage_id",
        "last_event_id", "event_trace_id", "event_type", "source_txn"
    };
    static String name(int i) {
        if (i < 32) {return HEADER[i];}
        if (i >= STRINGS) {return TEXT[i-STRINGS];}
        int k = i-32;
        return ENTITY[k/44]+"_"+DAYS[k/11%4]+"d_"+METRIC[k%11];
    }
    static boolean decimal(int i) {
        return i == 28 || (i >= 17 && i <= 21) || (i >= 32 && i < STRINGS && (i-32)%11 >= 5);
    }
    static void pack(java.nio.ByteBuffer out, org.apache.paimon.data.InternalRow row) {
        for (int i=0;i<STRINGS;i++) {
            if (row.isNullAt(i)) {throw new IllegalStateException(name(i));}
            out.putLong(decimal(i) ? row.getDecimal(i,18,2).toUnscaledLong() : row.getLong(i));
        }
        for (int i=STRINGS;i<FIELDS;i++) {
            if (row.isNullAt(i)) {throw new IllegalStateException(name(i));}
            byte[] bytes=row.getString(i).toBytes();
            if (bytes.length >= SLOT) {throw new IllegalStateException(name(i));}
            int next=out.position()+SLOT;
            out.put((byte)bytes.length).put(bytes);
            out.position(next);
        }
    }

    // Independent synthetic background sales, indexed by entity and UTC day.
    // Prefix sums allow two versions of a row to share the overlapping part of each window.
    private static final long[][][] sales = {
        new long[40000][], new long[1501][], new long[96004][], new long[97][]};
    private static final int DAYS_TOTAL = 40;
    private static final int N = 9;
    private static final double[] ACTIVITY = {0.18, 1900, 48, 29000};
    private static long[] series(int e, int id) {
        int k=e==0?id-100000:id;
        long[] values=sales[e][k];
        if (values != null) {return values;}
        values=new long[N*(DAYS_TOTAL+1)];
        SplittableRandom gen=new SplittableRandom(50000000L*(e+1)+id);
        double scale=ACTIVITY[e]*(0.3+1.4*gen.nextDouble());
        long price=1000+gen.nextInt(25000);
        for (int d=0;d<DAYS_TOTAL;d++) {
            long orders=(long)(scale*(0.65+0.7*gen.nextDouble())+gen.nextDouble());
            long paid=orders-(long)(orders*gen.nextDouble()*0.25+gen.nextDouble());
            long refunded=(long)(paid*gen.nextDouble()*0.09+gen.nextDouble());
            long units=paid+(long)(paid*gen.nextDouble()*0.65+gen.nextDouble());
            long gross=units*(long)(price*(0.9+0.2*gen.nextDouble()));
            long discount=(long)(gross*gen.nextDouble()*0.23);
            long freight=(long)(paid*gen.nextDouble()*800);
            long refund=paid==0?0:(gross-discount+freight)*refunded/paid;
            long[] day={orders*8+gen.nextInt(4+(int)orders*20),orders,paid,refunded,units,
                        gross,discount,freight,refund};
            for (int i=0;i<N;i++) {values[(d+1)*N+i]=values[d*N+i]+day[i];}
        }
        sales[e][k]=values;
        return values;
    }
    private static long at(long[] series,int day,long ms,int col) {
        int i=day*N+col;
        long total=series[i+N]-series[i];
        // Pro-rate monetary amounts by the day's completed payments/refunds, not by elapsed time.
        if (col>=5) {
            int j=day*N+(col==8?3:2);
            long count=series[j+N]-series[j];
            return series[i]+(count==0?0:total*(count*ms/DAY)/count);
        }
        return series[i]+total*ms/DAY;
    }
    private static final byte[] PADDING = new byte[SLOT];
    private static final String[] STATUS={"CREATED","PAID","PACKED","SHIPPED","DELIVERED","REFUNDED"};
    private static final String[] CHANNEL={"APP","WEB","STORE","MARKET","SOCIAL"};
    private static final String[] TITLE={"轻便背包","纯棉衬衫","跑步鞋","折叠雨伞","保温杯","蓝牙耳机","充电器","收纳箱"};
    private static final String[] COLOR={"黑色","银色","蓝色","白色"};
    private static String token(String type,long key) {
        // Deterministic opaque references with the appropriate entity lifetime.
        long x=key+type.hashCode()*0x9e3779b97f4a7c15L;
        x=(x^(x>>>30))*0xbf58476d1ce4e5b9L;
        x=(x^(x>>>27))*0x94d049bb133111ebL;
        return type+"-"+Long.toHexString(x^(x>>>31));
    }
    private static void emit(DataOutputStream out,long[] r) throws IOException {
        for (long v:r) {out.writeLong(v);}
        long stamp=r[30]-START+34*DAY;
        int day=(int)(stamp/DAY);
        long ms=stamp%DAY;
        long[] v=new long[N];
        for (int e=0;e<4;e++) {
            long[] series=series(e,(int)r[ENTITY_ID[e]]);
            for (int days:DAYS) {
                for (int i=0;i<N;i++) {
                    v[i]=at(series,day,ms,i)-at(series,day-days,ms,i);
                    out.writeLong(v[i]);
                }
                long net=v[5]-v[6]+v[7]-v[8];
                out.writeLong(net);
                out.writeLong(v[2]==0?0:net/v[2]);
            }
        }
        long id=r[0],buyer=r[2],sku=r[5],event=id*10000+r[31];
        int stage=(int)r[24];
        boolean paid=stage>=1, packed=stage>=2, sent=stage>=3, ad=id%5<2;
        String[] values={
            token("SO",id),token("M",id),token("LI",id),token("USR",buyer),token("DEV",buyer*4+r[11]),token("SES",id),
            token("REQ",id),token("CHK",id),token("CRT",id),token("ADDR",buyer),token("PH",buyer),paid?token("PAY",id):"",
            paid?token("BANK",id):"",packed?token("PICK",id):"",sent?token("SHIP",id):"",sent?"CN-"+r[29]:"",stage==5?token("RF",id):"",STATUS[stage],
            "TIER-"+r[12],token("SELL",r[3]),"店铺-"+r[3],token("PR",r[4]),token("SKU",sku),TITLE[(int)(r[6]%8)]+" "+r[4],
            COLOR[(int)(sku%4)]+"/"+(1+r[4]%7),"品牌-"+r[7],"类目-"+r[6],"CN-"+r[8],"CITY-"+r[9],r[14]+"-"+r[9],"WH-"+r[14],sent?"EXP-"+r[15]:"",
            CHANNEL[(int)r[10]],r[11]==0?"Android":r[11]==1?"iOS":"Web",paid?"METHOD-"+r[13]:"",r[22]==0?"":"PROMO-"+r[22],"CNY",r[14]%4==0?"MERCHANT":"WAREHOUSE",
            ad?"AD":"ORGANIC",ad?"CAM-"+(r[3]%50):"",ad?token("AD",r[4]):"",ad?token("CLK",id):"",token("LOY",buyer),token("SRC",id),
            token("EVT",event),token("TRACE",event),r[31]==0?"SNAPSHOT":STATUS[stage],token("TX",event)
        };
        if (values.length!=FIELDS-STRINGS) {throw new IllegalStateException();}
        for (String text:values) {
            byte[] bytes=text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            if (bytes.length>=SLOT) {throw new IllegalStateException(text);}
            out.writeByte(bytes.length);
            out.write(bytes);
            out.write(PADDING,0,SLOT-1-bytes.length);
        }
    }
}
