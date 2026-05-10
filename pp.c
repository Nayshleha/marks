/**
 * äÙÇã ÏİÊÑ ãÚÇãáÇÊ ãæÒÚ áÊÓÌíá ÚáÇãÇÊ ÇáØáÇÈ ÈÇÓÊÎÏÇã ÔÈßÇÊ ÇáäÙíÑ ááäÙíÑ (P2P)
 * 
 * ãáİ ãæÍÏ íÍÊæí Úáì ÌãíÚ ÇáãßæäÇÊ:
 * - åíÇßá ÇáÈíÇäÇÊ
 * - ÏİÊÑ ÇáãÚÇãáÇÊ
 * - æÙÇÆİ ÇáÔÈßÉ
 * - æÙÇÆİ ÇáÊÔİíÑ
 * - æÙÇÆİ ÇáÚÑÖ æÇáÊÍßã
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netdb.h>
#include <signal.h>
#include <time.h>

// ===== ÊÚÑíİÇÊ ËÇÈÊÉ =====
#define DEFAULT_PORT 8900
#define MAX_PEERS 100
#define MAX_CONNECTIONS 10
#define BUFFER_SIZE 4096
#define MAX_CONTENT_SIZE 1024
#define MAX_SIGNATURE_SIZE 256
#define MAX_TRANSACTIONS 10000

// ===== ÃäæÇÚ ÇáÚŞÏ =====
enum NodeType {
    NODE_EDUCATIONAL = 1,  // ãÄÓÓÉ ÊÚáíãíÉ
    NODE_AUTHORITY = 2,    // åíÆÉ ÇÚÊãÇÏ
    NODE_EMPLOYER = 3,     // ÌåÉ ÊæÙíİ
    NODE_STUDENT = 4       // ØÇáÈ
};

// ===== ÃäæÇÚ ÇáÑÓÇÆá =====
enum MessageType {
    MSG_HANDSHAKE = 1,          // ØáÈ ãÕÇİÍÉ
    MSG_HANDSHAKE_ACK,          // ÅŞÑÇÑ ÇáãÕÇİÍÉ
    MSG_PEER_LIST_REQUEST,      // ØáÈ ŞÇÆãÉ ÇáÚŞÏ
    MSG_PEER_LIST,              // ŞÇÆãÉ ÇáÚŞÏ
    MSG_TRANSACTION,            // ãÚÇãáÉ ÌÏíÏÉ
    MSG_BLOCK,                  // ßÊáÉ ÌÏíÏÉ
    MSG_QUERY_GRADE,            // ÇÓÊÚáÇã Úä ÚáÇãÉ
    MSG_QUERY_RESPONSE,         // ÑÏ Úáì ÇÓÊÚáÇã
    MSG_SYNC_REQUEST,           // ØáÈ ãÒÇãäÉ
    MSG_SYNC_RESPONSE           // ÑÏ Úáì ØáÈ ãÒÇãäÉ
};

// ===== åíÇßá ÇáÈíÇäÇÊ =====

// åíßá ÇáãÚÇãáÉ
typedef struct {
    unsigned long id;                      // ãÚÑİ ÇáãÚÇãáÉ
    time_t timestamp;                      // ØÇÈÚ ÇáæŞÊ
    unsigned long creator_id;              // ãÚÑİ ÇáÚŞÏÉ ÇáãäÔÆÉ
    char content[MAX_CONTENT_SIZE];        // ãÍÊæì ÇáãÚÇãáÉ
    char signature[MAX_SIGNATURE_SIZE];    // ÇáÊæŞíÚ ÇáÑŞãí
} Transaction;

// åíßá ÇáßÊáÉ
typedef struct {
    unsigned long id;                // ãÚÑİ ÇáßÊáÉ
    time_t timestamp;                // ØÇÈÚ ÇáæŞÊ
    char prev_hash[64];              // åÇÔ ÇáßÊáÉ ÇáÓÇÈŞÉ
    int transaction_count;           // ÚÏÏ ÇáãÚÇãáÇÊ
    Transaction transactions[100];   // ÇáãÚÇãáÇÊ İí ÇáßÊáÉ
    char hash[64];                   // åÇÔ ÇáßÊáÉ ÇáÍÇáíÉ
} Block;

// åíßá ÏİÊÑ ÇáãÚÇãáÇÊ
typedef struct {
    int block_count;                  // ÚÏÏ ÇáßÊá
    Block blocks[1000];               // ÇáßÊá
    int pending_transaction_count;    // ÚÏÏ ÇáãÚÇãáÇÊ ÇáãÚáŞÉ
    Transaction pending_transactions[100]; // ÇáãÚÇãáÇÊ ÇáãÚáŞÉ
    pthread_mutex_t lock;             // Şİá ááæÕæá ÇáãÊÒÇãä
} Ledger;

// åíßá ãÚáæãÇÊ ÇáÚŞÏÉ
typedef struct {
    unsigned long id;            // ãÚÑİ ÇáÚŞÏÉ
    char hostname[256];         // ÇÓã ÇáãÖíİ
    int port;                   // ÑŞã ÇáãäİĞ
    enum NodeType node_type;    // äæÚ ÇáÚŞÏÉ
} NodeInfo;

// åíßá ÚŞÏÉ İí ÇáÔÈßÉ
typedef struct {
    unsigned long id;           // ãÚÑİ ÇáÚŞÏÉ
    char hostname[256];         // ÇÓã ÇáãÖíİ
    int port;                   // ÑŞã ÇáãäİĞ
    enum NodeType node_type;    // äæÚ ÇáÚŞÏÉ
    int socket;                 // ãŞÈÖ ÇáÇÊÕÇá
    int is_connected;           // ÍÇáÉ ÇáÇÊÕÇá
} Peer;

// åíßá ŞÇÆãÉ ÇáÚŞÏ
typedef struct {
    Peer peers[MAX_PEERS];
    int count;
} PeerList;

// åíßá ÇáÑÓÇáÉ
typedef struct {
    enum MessageType type;      // äæÚ ÇáÑÓÇáÉ
    char data[BUFFER_SIZE];     // ÈíÇäÇÊ ÇáÑÓÇáÉ
    int sender_socket;          // ãŞÈÖ ÇáãÑÓá (ááÇÓÊÎÏÇã ÇáÏÇÎáí)
} Message;

// ===== ÇáãÊÛíÑÇÊ ÇáÚÇáãíÉ =====

// ãÚáæãÇÊ ÇáÚŞÏÉ ÇáÍÇáíÉ
NodeInfo current_node;

// ŞÇÆãÉ ÇáÚŞÏ ÇáãÚÑæİÉ İí ÇáÔÈßÉ
PeerList known_peers;

// ÏİÊÑ ÇáãÚÇãáÇÊ
Ledger global_ledger;

// ŞÇÆãÉ ÇáÇäÊÙÇÑ ááÑÓÇÆá ÇáãÓÊáãÉ ÇáÊí ÊÍÊÇÌ ãÚÇáÌÉ
pthread_mutex_t message_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
Message message_queue[100];
int message_queue_size = 0;

// ãİÇÊíÍ ÇáÊÔİíÑ (ãÈÓØÉ áÃÛÑÇÖ ÇáÚÑÖ)
char private_key[64] = "p2p_school_grades_private_key_12345";
char public_key[64] = "p2p_school_grades_public_key_12345";

// Úáã áÅíŞÇİ ÌãíÚ ÇáÎíæØ ÚäÏ ÅäåÇÁ ÇáÈÑäÇãÌ
volatile int running = 1;

// ===== ÅÚáÇäÇÊ ãÓÈŞÉ ááÏæÇá =====
void init_node(int port, char* node_type);
int connect_to_peer(const char* hostname, int port);
void process_message(int sender_sock, Message* message);
void* connection_handler(void* socket_desc);
void* message_processor(void* arg);
void propagate_transaction(Transaction* transaction);
int create_grade_transaction(const char* student_id, const char* course_id, float grade, const char* evaluation);
void display_peers();
void display_menu();
void handle_user_choice(int choice);
void handle_signal(int sig);
int create_server_socket(int port);
int create_connection(const char* hostname, int port);
int send_message(int socket, Message* message);
int receive_message(int socket, Message* message);
void* handle_connection(void* client_socket_ptr);
void* accept_connections(void* server_socket_ptr);
unsigned long generate_node_id(const char* hostname, int port);
void init_ledger();
int add_transaction_to_ledger(Transaction* transaction);
int verify_transaction(Transaction* transaction);
void serialize_transaction(Transaction* transaction, char* buffer, int max_size);
void deserialize_transaction(const char* buffer, Transaction* transaction);
unsigned long generate_transaction_id();
int get_student_grades(const char* student_id, char* output_buffer, int buffer_size);
void display_ledger_info();
void create_new_block();
void calculate_block_hash(Block* block, char* output_hash, int hash_size);
void init_crypto();
void sign_transaction(Transaction* transaction);
int verify_signature(Transaction* transaction);
void simple_hash(const char* input, char* output, int output_size);

// ===== æÙÇÆİ ÇáÊÔİíÑ =====

// ÊåíÆÉ æÙÇÆİ ÇáÊÔİíÑ
void init_crypto() {
    // İí ÊØÈíŞ ÍŞíŞí¡ åäÇ íÊã ÊæáíÏ ÃÒæÇÌ ÇáãİÇÊíÍ æÊÍãíá ÇáÔåÇÏÇÊ
    srand(time(NULL)); // ÊåíÆÉ ãæáÏ ÇáÃÑŞÇã ÇáÚÔæÇÆíÉ
    printf("Êã ÊåíÆÉ æÙÇÆİ ÇáÊÔİíÑ\n");
}

// æÙíİÉ åÇÔ ÈÓíØÉ (áÃÛÑÇÖ ÇáÚÑÖ İŞØ)
void simple_hash(const char* input, char* output, int output_size) {
    unsigned long hash = 5381;
    int c;
    
    while ((c = *input++)) {
        hash = ((hash << 5) + hash) + c; // hash * 33 + c
    }
    
    // ÊÍæíá ÇáŞíãÉ Åáì ÓáÓáÉ åíßÓ
    snprintf(output, output_size, "%016lx", hash);
}

// ÊæŞíÚ ãÚÇãáÉ
void sign_transaction(Transaction* transaction) {
    // ÊÌåíÒ ÇáÈíÇäÇÊ ááÊæŞíÚ
    char data_to_sign[4096];
    snprintf(data_to_sign, sizeof(data_to_sign), 
             "%lu|%ld|%lu|%s|%s", 
             transaction->id, 
             transaction->timestamp, 
             transaction->creator_id, 
             transaction->content, 
             private_key);
    
    // ÊæŞíÚ ÇáÈíÇäÇÊ (åÇÔ ÈÓíØ ááÚÑÖ)
    simple_hash(data_to_sign, transaction->signature, MAX_SIGNATURE_SIZE);
}

// ÇáÊÍŞŞ ãä ÊæŞíÚ ãÚÇãáÉ
int verify_signature(Transaction* transaction) {
    // ÊÌåíÒ ÇáÈíÇäÇÊ ááÊÍŞŞ
    char data_to_verify[4096];
    snprintf(data_to_verify, sizeof(data_to_verify), 
             "%lu|%ld|%lu|%s|%s", 
             transaction->id, 
             transaction->timestamp, 
             transaction->creator_id, 
             transaction->content, 
             private_key); // İí ÊØÈíŞ ÍŞíŞí¡ äÓÊÎÏã ÇáãİÊÇÍ ÇáÚÇã ááÚŞÏÉ ÇáãäÔÆÉ
    
    // ÅÚÇÏÉ ÍÓÇÈ ÇáÊæŞíÚ ááÊÍŞŞ
    char expected_signature[MAX_SIGNATURE_SIZE];
    simple_hash(data_to_verify, expected_signature, MAX_SIGNATURE_SIZE);
    
    // ãŞÇÑäÉ ÇáÊæŞíÚ ÇáãÍÓæÈ ãÚ ÇáãÎÒä
    return (strcmp(transaction->signature, expected_signature) == 0);
}

// ÍÓÇÈ åÇÔ ßÊáÉ
void calculate_block_hash(Block* block, char* output_hash, int hash_size) {
    // ÊÌåíÒ ÈíÇäÇÊ ÇáßÊáÉ ááåÇÔ
    char block_data[16384] = "";
    char temp[1024];
    
    // ÅÖÇİÉ ãÚÑİ ÇáßÊáÉ æØÇÈÚ ÇáæŞÊ
    sprintf(temp, "%lu|%ld|", block->id, block->timestamp);
    strcat(block_data, temp);
    
    // ÅÖÇİÉ åÇÔ ÇáßÊáÉ ÇáÓÇÈŞÉ
    strcat(block_data, block->prev_hash);
    strcat(block_data, "|");
    
    // ÅÖÇİÉ ÇáãÚÇãáÇÊ
    for (int i = 0; i < block->transaction_count; i++) {
        Transaction* tx = &block->transactions[i];
        
        sprintf(temp, "%lu|%ld|%lu|%s|%s|", 
               tx->id, tx->timestamp, tx->creator_id, tx->content, tx->signature);
        
        // ÇáÊÍŞŞ ãä ÚÏã ÊÌÇæÒ ÍÌã ÇáÈíÇäÇÊ
        if (strlen(block_data) + strlen(temp) < sizeof(block_data) - 1) {
            strcat(block_data, temp);
        }
    }
    
    // ÍÓÇÈ ÇáåÇÔ
    simple_hash(block_data, output_hash, hash_size);
}

// ===== æÙÇÆİ ÏİÊÑ ÇáãÚÇãáÇÊ =====

// ÊåíÆÉ ÏİÊÑ ÇáãÚÇãáÇÊ
void init_ledger() {
    // ÊåíÆÉ ÇáŞİá
    pthread_mutex_init(&global_ledger.lock, NULL);
    
    // ÊåíÆÉ ÏİÊÑ ÇáãÚÇãáÇÊ
    global_ledger.block_count = 0;
    global_ledger.pending_transaction_count = 0;
    
    // ÅäÔÇÁ ßÊáÉ ÇáÈÏÇíÉ (ßÊáÉ ÇáÃÓÇÓ)
    Block genesis_block;
    genesis_block.id = 0;
    genesis_block.timestamp = time(NULL);
    strcpy(genesis_block.prev_hash, "0000000000000000000000000000000000000000000000000000000000000000");
    genesis_block.transaction_count = 0;
    
    // ÍÓÇÈ åÇÔ ßÊáÉ ÇáÈÏÇíÉ
    calculate_block_hash(&genesis_block, genesis_block.hash, sizeof(genesis_block.hash));
    
    // ÅÖÇİÉ ßÊáÉ ÇáÈÏÇíÉ Åáì ÇáÏİÊÑ
    pthread_mutex_lock(&global_ledger.lock);
    global_ledger.blocks[0] = genesis_block;
    global_ledger.block_count = 1;
    pthread_mutex_unlock(&global_ledger.lock);
    
    printf("Êã ÊåíÆÉ ÏİÊÑ ÇáãÚÇãáÇÊ ÈßÊáÉ ÇáÈÏÇíÉ (hash: %.10s...)\n", genesis_block.hash);
}

// ÅÖÇİÉ ãÚÇãáÉ ÌÏíÏÉ Åáì ŞÇÆãÉ ÇáãÚÇãáÇÊ ÇáãÚáŞÉ
int add_transaction_to_ledger(Transaction* transaction) {
    pthread_mutex_lock(&global_ledger.lock);
    
    // ÇáÊÍŞŞ ãä æÌæÏ ãÓÇÍÉ ßÇİíÉ
    if (global_ledger.pending_transaction_count >= 100) {
        printf("ŞÇÆãÉ ÇáãÚÇãáÇÊ ÇáãÚáŞÉ ããÊáÆÉ¡ íÊã ÅäÔÇÁ ßÊáÉ ÌÏíÏÉ...\n");
        create_new_block();
    }
    
    // ÅÖÇİÉ ÇáãÚÇãáÉ Åáì ŞÇÆãÉ ÇáÇäÊÙÇÑ
    global_ledger.pending_transactions[global_ledger.pending_transaction_count] = *transaction;
    global_ledger.pending_transaction_count++;
    
    // ÅĞÇ æÕáäÇ áÍÏ ãÚíä ãä ÇáãÚÇãáÇÊ¡ ääÔÆ ßÊáÉ ÌÏíÏÉ
    if (global_ledger.pending_transaction_count >= 10) {
        create_new_block();
    }
    
    pthread_mutex_unlock(&global_ledger.lock);
    return 1;
}

// ÅäÔÇÁ ßÊáÉ ÌÏíÏÉ ãä ÇáãÚÇãáÇÊ ÇáãÚáŞÉ
void create_new_block() {
    // ÇáÊÃßÏ ãä æÌæÏ ãÚÇãáÇÊ ãÚáŞÉ
    if (global_ledger.pending_transaction_count == 0) {
        return;
    }
    
    // ÇáÊÍŞŞ ãä æÌæÏ ãÓÇÍÉ ááßÊá
    if (global_ledger.block_count >= 1000) {
        printf("ÏİÊÑ ÇáãÚÇãáÇÊ ããÊáÆ¡ áÇ íãßä ÅÖÇİÉ ßÊá ÌÏíÏÉ\n");
        return;
    }
    
    // ÅäÔÇÁ ßÊáÉ ÌÏíÏÉ
    Block new_block;
    new_block.id = global_ledger.block_count;
    new_block.timestamp = time(NULL);
    
    // äÓÎ åÇÔ ÇáßÊáÉ ÇáÓÇÈŞÉ
    strcpy(new_block.prev_hash, global_ledger.blocks[global_ledger.block_count - 1].hash);
    
    // äÓÎ ÇáãÚÇãáÇÊ ÇáãÚáŞÉ Åáì ÇáßÊáÉ
    int transactions_to_add = global_ledger.pending_transaction_count;
    if (transactions_to_add > 100) {
        transactions_to_add = 100; // ÇáÍÏ ÇáÃŞÕì ááãÚÇãáÇÊ İí ßÊáÉ æÇÍÏÉ
    }
    
    new_block.transaction_count = transactions_to_add;
    for (int i = 0; i < transactions_to_add; i++) {
        new_block.transactions[i] = global_ledger.pending_transactions[i];
    }
    
    // ÍÓÇÈ åÇÔ ÇáßÊáÉ
    calculate_block_hash(&new_block, new_block.hash, sizeof(new_block.hash));
    
    // ÅÖÇİÉ ÇáßÊáÉ Åáì ÇáÏİÊÑ
    global_ledger.blocks[global_ledger.block_count] = new_block;
    global_ledger.block_count++;
    
    // ÅÒÇáÉ ÇáãÚÇãáÇÊ ÇáÊí ÊãÊ ÅÖÇİÊåÇ ãä ŞÇÆãÉ ÇáÇäÊÙÇÑ
    for (int i = transactions_to_add; i < global_ledger.pending_transaction_count; i++) {
        global_ledger.pending_transactions[i - transactions_to_add] = global_ledger.pending_transactions[i];
    }
    
    global_ledger.pending_transaction_count -= transactions_to_add;
    
    printf("Êã ÅäÔÇÁ ßÊáÉ ÌÏíÏÉ (ID: %lu, hash: %.10s...)\n", new_block.id, new_block.hash);
}

// ÇáÊÍŞŞ ãä ÕÍÉ ÇáãÚÇãáÉ
int verify_transaction(Transaction* transaction) {
    // ÇáÊÍŞŞ ãä æÌæÏ ÇáãÚÇãáÉ ãÓÈŞÇğ İí ÇáÏİÊÑ
    pthread_mutex_lock(&global_ledger.lock);
    
    for (int i = 0; i < global_ledger.block_count; i++) {
        Block* block = &global_ledger.blocks[i];
        for (int j = 0; j < block->transaction_count; j++) {
            if (block->transactions[j].id == transaction->id) {
                pthread_mutex_unlock(&global_ledger.lock);
                printf("ÇáãÚÇãáÉ ãæÌæÏÉ ÈÇáİÚá İí ÇáÏİÊÑ (ßÊáÉ: %lu)\n", block->id);
                return 0;
            }
        }
    }
    
    // ÇáÊÍŞŞ ãä æÌæÏ ÇáãÚÇãáÉ İí ŞÇÆãÉ ÇáãÚáŞÉ
    for (int i = 0; i < global_ledger.pending_transaction_count; i++) {
        if (global_ledger.pending_transactions[i].id == transaction->id) {
            pthread_mutex_unlock(&global_ledger.lock);
            printf("ÇáãÚÇãáÉ ãæÌæÏÉ ÈÇáİÚá İí ŞÇÆãÉ ÇáãÚáŞÉ\n");
            return 0;
        }
    }
    
    pthread_mutex_unlock(&global_ledger.lock);
    
    // ÇáÊÍŞŞ ãä ÇáÊæŞíÚ
    if (verify_signature(transaction)) {
        return 1;
    } else {
        printf("İÔá ÇáÊÍŞŞ ãä ÊæŞíÚ ÇáãÚÇãáÉ\n");
        return 0;
    }
}

// ÊÍæíá ÇáãÚÇãáÉ Åáì ÓáÓáÉ
void serialize_transaction(Transaction* transaction, char* buffer, int max_size) {
    snprintf(buffer, max_size,
             "%lu|%ld|%lu|%s|%s",
             transaction->id,
             transaction->timestamp,
             transaction->creator_id,
             transaction->content,
             transaction->signature);
}

// ÊÍæíá ÇáÓáÓáÉ Åáì ãÚÇãáÉ
void deserialize_transaction(const char* buffer, Transaction* transaction) {
    sscanf(buffer, "%lu|%ld|%lu|%[^|]|%s",
           &transaction->id,
           &transaction->timestamp,
           &transaction->creator_id,
           transaction->content,
           transaction->signature);
}

// ÊæáíÏ ãÚÑİ İÑíÏ ááãÚÇãáÉ
unsigned long generate_transaction_id() {
    static unsigned long last_id = 0;
    pthread_mutex_lock(&global_ledger.lock);
    unsigned long id = time(NULL) * 1000 + (++last_id % 1000);
    pthread_mutex_unlock(&global_ledger.lock);
    return id;
}

// ÇÓÊÑÌÇÚ ÚáÇãÇÊ ØÇáÈ ãÍÏÏ
int get_student_grades(const char* student_id, char* output_buffer, int buffer_size) {
    pthread_mutex_lock(&global_ledger.lock);
    
    output_buffer[0] = '\0'; // ÊåíÆÉ ÇáãÎÑÌ
    int grades_found = 0;
    
    // ÇáÈÍË İí ÇáßÊá ÇáãÄßÏÉ
    for (int i = 0; i < global_ledger.block_count; i++) {
        Block* block = &global_ledger.blocks[i];
        for (int j = 0; j < block->transaction_count; j++) {
            Transaction* transaction = &block->transactions[j];
            
            // ÇáÊÍŞŞ ããÇ ÅĞÇ ßÇäÊ ÇáãÚÇãáÉ ÊÊÚáŞ ÈÇáØÇáÈ
            char grade_prefix[64];
            sprintf(grade_prefix, "GRADE|%s|", student_id);
            
            if (strncmp(transaction->content, grade_prefix, strlen(grade_prefix)) == 0) {
                // ÇÓÊÎÑÇÌ ãÚáæãÇÊ ÇáÚáÇãÉ
                char course_id[64];
                float grade;
                char evaluation[256];
                
                // ãÍÇæáÉ ÇÓÊÎÑÇÌ ÇáÈíÇäÇÊ
                if (sscanf(transaction->content, "GRADE|%*[^|]|%[^|]|%f|%[^|]",
                           course_id, &grade, evaluation) >= 2) {
                    char grade_info[512];
                    char timestamp_str[64];
                    struct tm* timeinfo = localtime(&transaction->timestamp);
                    strftime(timestamp_str, sizeof(timestamp_str), "%Y-%m-%d %H:%M:%S", timeinfo);
                    
                    sprintf(grade_info, "ÇáãŞÑÑ: %s, ÇáÚáÇãÉ: %.2f, ÇáÊŞííã: %s, ÇáÊÇÑíÎ: %s\n",
                            course_id, grade, evaluation, timestamp_str);
                    
                    // ÇáÊÍŞŞ ãä ÊæİÑ ÇáãÓÇÍÉ
                    if (strlen(output_buffer) + strlen(grade_info) < buffer_size - 1) {
                        strcat(output_buffer, grade_info);
                        grades_found++;
                    } else {
                        // áíÓ åäÇß ãÓÇÍÉ ßÇİíÉ
                        strcat(output_buffer, "... æÇáãÒíÏ (Êã ÇŞÊÕÇÕ ÇáäÊÇÆÌ)");
                        break;
                    }
                }
            }
        }
    }
    
    // ÇáÈÍË İí ÇáãÚÇãáÇÊ ÇáãÚáŞÉ
    for (int i = 0; i < global_ledger.pending_transaction_count; i++) {
        Transaction* transaction = &global_ledger.pending_transactions[i];
        
        // ÇáÊÍŞŞ ããÇ ÅĞÇ ßÇäÊ ÇáãÚÇãáÉ ÊÊÚáŞ ÈÇáØÇáÈ
        char grade_prefix[64];
        sprintf(grade_prefix, "GRADE|%s|", student_id);
        
        if (strncmp(transaction->content, grade_prefix, strlen(grade_prefix)) == 0) {
            // ÇÓÊÎÑÇÌ ãÚáæãÇÊ ÇáÚáÇãÉ
            char course_id[64];
            float grade;
            char evaluation[256];
            
            // ãÍÇæáÉ ÇÓÊÎÑÇÌ ÇáÈíÇäÇÊ
            if (sscanf(transaction->content, "GRADE|%*[^|]|%[^|]|%f|%[^|]",
                       course_id, &grade, evaluation) >= 2) {
                char grade_info[512];
                char timestamp_str[64];
                struct tm* timeinfo = localtime(&transaction->timestamp);
                strftime(timestamp_str, sizeof(timestamp_str), "%Y-%m-%d %H:%M:%S", timeinfo);
                
                sprintf(grade_info, "ÇáãŞÑÑ: %s, ÇáÚáÇãÉ: %.2f, ÇáÊŞííã: %s, ÇáÊÇÑíÎ: %s (ãÚáŞ)\n",
                        course_id, grade, evaluation, timestamp_str);
                
                // ÇáÊÍŞŞ ãä ÊæİÑ ÇáãÓÇÍÉ
                if (strlen(output_buffer) + strlen(grade_info) < buffer_size - 1) {
                    strcat(output_buffer, grade_info);
                    grades_found++;
                } else {
                    // áíÓ åäÇß ãÓÇÍÉ ßÇİíÉ
                    strcat(output_buffer, "... æÇáãÒíÏ (Êã ÇŞÊÕÇÕ ÇáäÊÇÆÌ)");
                    break;
                }
            }
        }
    }
    
    pthread_mutex_unlock(&global_ledger.lock);
    return grades_found;
}

// ÚÑÖ ãÚáæãÇÊ ÇáÏİÊÑ
void display_ledger_info() {
    pthread_mutex_lock(&global_ledger.lock);
    
    printf("\n=== ãÚáæãÇÊ ÏİÊÑ ÇáãÚÇãáÇÊ ===\n");
    printf("ÚÏÏ ÇáßÊá: %d\n", global_ledger.block_count);
    printf("ÇáãÚÇãáÇÊ ÇáãÚáŞÉ: %d\n", global_ledger.pending_transaction_count);
    
    int total_transactions = 0;
    for (int i = 0; i < global_ledger.block_count; i++) {
        total_transactions += global_ledger.blocks[i].transaction_count;
    }
    
    printf("ÅÌãÇáí ÇáãÚÇãáÇÊ ÇáãÄßÏÉ: %d\n", total_transactions);
    
    // ÚÑÖ ÂÎÑ 5 ßÊá
    printf("\nÂÎÑ ÇáßÊá:\n");
    int start_block = global_ledger.block_count > 5 ? global_ledger.block_count - 5 : 0;
    for (int i = start_block; i < global_ledger.block_count; i++) {
        Block* block = &global_ledger.blocks[i];
        
        char timestamp_str[64];
        struct tm* timeinfo = localtime(&block->timestamp);
        strftime(timestamp_str, sizeof(timestamp_str), "%Y-%m-%d %H:%M:%S", timeinfo);
        
        printf("ßÊáÉ #%lu: %d ãÚÇãáÇÊ¡ ÇáÊÇÑíÎ: %s¡ ÇáåÇÔ: %.10s...\n",
               block->id, block->transaction_count, timestamp_str, block->hash);
    }
    
    pthread_mutex_unlock(&global_ledger.lock);
}

// ===== æÙÇÆİ ÇáÔÈßÉ =====

// ÅäÔÇÁ ÓæßÊ ÇÓÊãÇÚ
int create_server_socket(int port) {
    int server_socket;
    struct sockaddr_in server_addr;
    
    // ÅäÔÇÁ ÇáÓæßÊ
    server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server_socket < 0) {
        perror("İÔá ÅäÔÇÁ ÇáÓæßÊ");
        return -1;
    }
    
    // ÅÚÏÇÏ ÎíÇÑÇÊ ÇáÓæßÊ
    int option = 1;
    setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &option, sizeof(option));
    
    // ÅÚÏÇÏ ÚäæÇä ÇáÓæßÊ
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);
    
    // ÑÈØ ÇáÓæßÊ ÈÇáÚäæÇä
    if (bind(server_socket, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("İÔá ÑÈØ ÇáÓæßÊ ÈÇáÚäæÇä");
        close(server_socket);
        return -1;
    }
    
    // ÈÏÁ ÇáÇÓÊãÇÚ ááÇÊÕÇáÇÊ
    if (listen(server_socket, 10) < 0) {
        perror("İÔá ÇáÇÓÊãÇÚ ááÇÊÕÇáÇÊ");
        close(server_socket);
        return -1;
    }
    
    return server_socket;
}

// ÅäÔÇÁ ÇÊÕÇá ãÚ ÚŞÏÉ ÃÎÑì
int create_connection(const char* hostname, int port) {
    int sock;
    struct sockaddr_in server_addr;
    struct hostent* server;
    
    // ÅäÔÇÁ ÇáÓæßÊ
    sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("İÔá ÅäÔÇÁ ÇáÓæßÊ");
        return -1;
    }
    
    // ÇáÍÕæá Úáì ãÚáæãÇÊ ÇáãÖíİ
    server = gethostbyname(hostname);
    if (server == NULL) {
        fprintf(stderr, "İÔá ÇáÚËæÑ Úáì ÇáãÖíİ %s\n", hostname);
        close(sock);
        return -1;
    }
    
    // ÅÚÏÇÏ ÚäæÇä ÇáÓæßÊ
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    memcpy(&server_addr.sin_addr.s_addr, server->h_addr, server->h_length);
    server_addr.sin_port = htons(port);
    
    // ÇáÇÊÕÇá ÈÇáÓæßÊ
    if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("İÔá ÇáÇÊÕÇá ÈÇáÚŞÏÉ");
        close(sock);
        return -1;
    }
    
    return sock;
}

// ÅÑÓÇá ÑÓÇáÉ Åáì ÚŞÏÉ ÃÎÑì
int send_message(int socket, Message* message) {
    // ÅÑÓÇá äæÚ ÇáÑÓÇáÉ
    if (send(socket, &message->type, sizeof(message->type), 0) != sizeof(message->type)) {
        perror("İÔá ÅÑÓÇá äæÚ ÇáÑÓÇáÉ");
        return -1;
    }
    
    // ÅÑÓÇá Øæá ÇáÈíÇäÇÊ
    size_t data_len = strlen(message->data);
    if (send(socket, &data_len, sizeof(data_len), 0) != sizeof(data_len)) {
        perror("İÔá ÅÑÓÇá Øæá ÇáÈíÇäÇÊ");
        return -1;
    }
    
    // ÅÑÓÇá ÇáÈíÇäÇÊ
    if (send(socket, message->data, data_len, 0) != data_len) {
        perror("İÔá ÅÑÓÇá ÇáÈíÇäÇÊ");
        return -1;
    }
    
    return 0;
}

// ÇÓÊŞÈÇá ÑÓÇáÉ ãä ÚŞÏÉ ÃÎÑì
int receive_message(int socket, Message* message) {
    // ÇÓÊŞÈÇá äæÚ ÇáÑÓÇáÉ
    if (recv(socket, &message->type, sizeof(message->type), 0) != sizeof(message->type)) {
        // ŞÏ íßæä ÇáÇÊÕÇá ŞÏ ÇäŞØÚ
        return -1;
    }
    
    // ÇÓÊŞÈÇá Øæá ÇáÈíÇäÇÊ
    size_t data_len;
    if (recv(socket, &data_len, sizeof(data_len), 0) != sizeof(data_len)) {
        perror("İÔá ÇÓÊŞÈÇá Øæá ÇáÈíÇäÇÊ");
        return -1;
    }
    
    // ÇáÊÍŞŞ ãä ÕÍÉ Øæá ÇáÈíÇäÇÊ
    if (data_len > sizeof(message->data) - 1) {
        fprintf(stderr, "Øæá ÇáÈíÇäÇÊ ÃßÈÑ ãä ÇáãÓÇÍÉ ÇáãÊÇÍÉ (%zu > %zu)\n", 
                data_len, sizeof(message->data) - 1);
        return -1;
    }
    
    // ÇÓÊŞÈÇá ÇáÈíÇäÇÊ
    int bytes_received = 0;
    while (bytes_received < data_len) {
        int result = recv(socket, message->data + bytes_received, data_len - bytes_received, 0);
        if (result <= 0) {
            perror("İÔá ÇÓÊŞÈÇá ÇáÈíÇäÇÊ");
            return -1;
        }
        bytes_received += result;
    }
    
    // ÅÖÇİÉ äåÇíÉ ÇáÓáÓáÉ
    message->data[data_len] = '\0';
    
    return 0;
}

// ãÚÇáÌ ÎíØ ÇáÇÊÕÇá
void* handle_connection(void* client_socket_ptr) {
    // äÓÎ ãŞÈÖ ÇáÓæßÊ Ëã ÊÍÑíÑ ÇáĞÇßÑÉ
    int client_socket = *(int*)client_socket_ptr;
    free(client_socket_ptr);
    
    // ÇÓÊŞÈÇá ÇáÑÓÇÆá ãä åĞÇ ÇáÇÊÕÇá
    Message message;
    while (running && receive_message(client_socket, &message) > 0) {
        // ÅÖÇİÉ ÇáÑÓÇáÉ Åáì ŞÇÆãÉ ÇáÇäÊÙÇÑ ááãÚÇáÌÉ
        pthread_mutex_lock(&message_queue_mutex);
        if (message_queue_size < 100) {
            message_queue[message_queue_size].type = message.type;
            strcpy(message_queue[message_queue_size].data, message.data);
            message_queue[message_queue_size].sender_socket = client_socket;
            message_queue_size++;
        }
        pthread_mutex_unlock(&message_queue_mutex);
    }
    
    // ÅÛáÇŞ ÇáÇÊÕÇá æÊÍÏíË ŞÇÆãÉ ÇáÚŞÏ
    for (int i = 0; i < known_peers.count; i++) {
        if (known_peers.peers[i].socket == client_socket) {
            printf("ÇäŞØÚ ÇáÇÊÕÇá ãÚ ÇáÚŞÏÉ %lu\n", known_peers.peers[i].id);
            known_peers.peers[i].is_connected = 0;
            break;
        }
    }
    
    close(client_socket);
    return NULL;
}

// æÙíİÉ ÎíØ ŞÈæá ÇáÇÊÕÇáÇÊ
void* accept_connections(void* server_socket_ptr) {
    int server_socket = *(int*)server_socket_ptr;
    struct sockaddr_in client_addr;
    socklen_t client_addr_len = sizeof(client_addr);
    
    while (running) {
        // ŞÈæá ÇÊÕÇá ÌÏíÏ
        int client_socket = accept(server_socket, (struct sockaddr*)&client_addr, &client_addr_len);
        if (client_socket < 0) {
            if (running) {
                perror("İÔá ŞÈæá ÇáÇÊÕÇá");
            }
            continue;
        }
        
        printf("Êã ŞÈæá ÇÊÕÇá ÌÏíÏ ãä %s:%d\n", 
               inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));
        
        // ÅäÔÇÁ ÎíØ ÌÏíÏ áãÚÇáÌÉ ÇáÇÊÕÇá
        pthread_t thread;
        int* new_sock = (int*)malloc(sizeof(int));
        *new_sock = client_socket;
        
        if (pthread_create(&thread, NULL, handle_connection, new_sock) < 0) {
            perror("İÔá ÅäÔÇÁ ÎíØ ÌÏíÏ");
            close(client_socket);
            free(new_sock);
        } else {
            // İÕá ÇáÎíØ
            pthread_detach(thread);
        }
    }
    
    return NULL;
}

// ÊæáíÏ ãÚÑİ İÑíÏ ááÚŞÏÉ
unsigned long generate_node_id(const char* hostname, int port) {
    unsigned long id = 0;
    
    // ÍÓÇÈ åÇÔ ÈÓíØ ãä ÇÓã ÇáãÖíİ æÑŞã ÇáãäİĞ
    for (int i = 0; hostname[i] != '\0'; i++) {
        id = (id * 31) + hostname[i];
    }
    
    id = (id * 31) + port;
    
    return id;
}

// ===== æÙÇÆİ ÇáÚŞÏÉ ÇáÑÆíÓíÉ =====

// ÊåíÆÉ ÇáÚŞÏÉ
void init_node(int port, char* node_type) {
    // ÊåíÆÉ ãÚáæãÇÊ ÇáÚŞÏÉ
    current_node.port = port;
    gethostname(current_node.hostname, sizeof(current_node.hostname));
    current_node.id = generate_node_id(current_node.hostname, port);
    
    if (strcmp(node_type, "edu") == 0) {
        current_node.node_type = NODE_EDUCATIONAL;
        printf("Êã ÊåíÆÉ ÇáÚŞÏÉ ßãÄÓÓÉ ÊÚáíãíÉ (ID: %lu)\n", current_node.id);
    } else if (strcmp(node_type, "authority") == 0) {
        current_node.node_type = NODE_AUTHORITY;
        printf("Êã ÊåíÆÉ ÇáÚŞÏÉ ßåíÆÉ ÇÚÊãÇÏ (ID: %lu)\n", current_node.id);
    } else if (strcmp(node_type, "employer") == 0) {
        current_node.node_type = NODE_EMPLOYER;
        printf("Êã ÊåíÆÉ ÇáÚŞÏÉ ßÌåÉ ÊæÙíİ (ID: %lu)\n", current_node.id);
    } else if (strcmp(node_type, "student") == 0) {
        current_node.node_type = NODE_STUDENT;
        printf("Êã ÊåíÆÉ ÇáÚŞÏÉ ßØÇáÈ (ID: %lu)\n", current_node.id);
    } else {
        current_node.node_type = NODE_EDUCATIONAL; // ÇİÊÑÇÖí
        printf("Êã ÊåíÆÉ ÇáÚŞÏÉ ßãÄÓÓÉ ÊÚáíãíÉ (ID: %lu)\n", current_node.id);
    }
    
    // ÊåíÆÉ ŞÇÆãÉ ÇáÚŞÏ
    known_peers.count = 0;
    
    // ÊåíÆÉ ÏİÊÑ ÇáãÚÇãáÇÊ
    init_ledger();
    
    // ÊåíÆÉ æÙÇÆİ ÇáÊÔİíÑ
    init_crypto();
}

// ÇáÇÊÕÇá ÈÚŞÏÉ ÃÎÑì ãÚÑæİÉ İí ÇáÔÈßÉ
int connect_to_peer(const char* hostname, int port) {
    if (known_peers.count >= MAX_PEERS) {
        printf("Êã ÇáæÕæá ááÍÏ ÇáÃŞÕì ãä ÇáÚŞÏ ÇáãÊÕáÉ\n");
        return -1;
    }
    
    // ÅäÔÇÁ ÇÊÕÇá ãÚ ÇáÚŞÏÉ
    int sock = create_connection(hostname, port);
    if (sock < 0) {
        printf("İÔá ÇáÇÊÕÇá ÈÇáÚŞÏÉ %s:%d\n", hostname, port);
        return -1;
    }
    
    // ÅÑÓÇá ãÚáæãÇÊ ÇáÚŞÏÉ ÇáÍÇáíÉ
    Message handshake_msg;
    handshake_msg.type = MSG_HANDSHAKE;
    sprintf(handshake_msg.data, "%lu|%s|%d|%d", 
           current_node.id, current_node.hostname, 
           current_node.port, current_node.node_type);
    
    if (send_message(sock, &handshake_msg) < 0) {
        printf("İÔá ÅÑÓÇá ÑÓÇáÉ ÇáãÕÇİÍÉ\n");
        close(sock);
        return -1;
    }
    
    // ÇÓÊŞÈÇá ÇáÑÏ
    Message response;
    if (receive_message(sock, &response) < 0) {
        printf("İÔá ÇÓÊŞÈÇá ÑÏ ÇáãÕÇİÍÉ\n");
        close(sock);
        return -1;
    }
    
    if (response.type == MSG_HANDSHAKE_ACK) {
        // ÅÖÇİÉ ÇáÚŞÏÉ Åáì ŞÇÆãÉ ÇáÚŞÏ ÇáãÚÑæİÉ
        unsigned long peer_id;
        char peer_hostname[256];
        int peer_port, peer_type;
        
        sscanf(response.data, "%lu|%255[^|]|%d|%d", 
              &peer_id, peer_hostname, &peer_port, &peer_type);
        
        // ÇáÊÍŞŞ ãä ÚÏã æÌæÏ ÇáÚŞÏÉ ãÓÈŞÇğ
        for (int i = 0; i < known_peers.count; i++) {
            if (known_peers.peers[i].id == peer_id) {
                printf("ÇáÚŞÏÉ %lu ãæÌæÏÉ ãÓÈŞÇğ İí ÇáŞÇÆãÉ\n", peer_id);
                close(sock);
                return -1;
            }
        }
        
        // ÅÖÇİÉ ÇáÚŞÏÉ Åáì ÇáŞÇÆãÉ
        known_peers.peers[known_peers.count].id = peer_id;
        strcpy(known_peers.peers[known_peers.count].hostname, peer_hostname);
        known_peers.peers[known_peers.count].port = peer_port;
        known_peers.peers[known_peers.count].node_type = peer_type;
        known_peers.peers[known_peers.count].socket = sock;
        known_peers.peers[known_peers.count].is_connected = 1;
        known_peers.count++;
        
        printf("Êã ÇáÇÊÕÇá ÈÇáÚŞÏÉ %s:%d (ID: %lu)\n", peer_hostname, peer_port, peer_id);
        
        // ØáÈ ŞÇÆãÉ ÇáÚŞÏ ãä ÇáÚŞÏÉ ÇáÌÏíÏÉ
        Message peer_list_req;
        peer_list_req.type = MSG_PEER_LIST_REQUEST;
        sprintf(peer_list_req.data, "%lu", current_node.id);
        
        if (send_message(sock, &peer_list_req) < 0) {
            printf("İÔá ÅÑÓÇá ØáÈ ŞÇÆãÉ ÇáÚŞÏ\n");
        }
        
        return sock;
    } else {
        printf("ÇÓÊŞÈÇá ÑÏ ÛíÑ ãÊæŞÚ ááãÕÇİÍÉ\n");
        close(sock);
        return -1;
    }
}

// ãÚÇáÌÉ ÇáÑÓÇÆá ÇáæÇÑÏÉ ãä ÇáÚŞÏ ÇáÃÎÑì
void process_message(int sender_sock, Message* message) {
    // ÍÓÈ äæÚ ÇáÑÓÇáÉ
    switch (message->type) {
        case MSG_HANDSHAKE: {
            // ÇÓÊŞÈÇá ãÚáæãÇÊ ÚŞÏÉ ÌÏíÏÉ
            unsigned long peer_id;
            char peer_hostname[256];
            int peer_port, peer_type;
            
            sscanf(message->data, "%lu|%255[^|]|%d|%d", 
                  &peer_id, peer_hostname, &peer_port, &peer_type);
            
            // ÇáÊÍŞŞ ãä ÚÏã æÌæÏ ÇáÚŞÏÉ ãÓÈŞÇğ
            int exists = 0;
            for (int i = 0; i < known_peers.count; i++) {
                if (known_peers.peers[i].id == peer_id) {
                    exists = 1;
                    break;
                }
            }
            
            if (!exists && known_peers.count < MAX_PEERS) {
                // ÅÖÇİÉ ÇáÚŞÏÉ Åáì ÇáŞÇÆãÉ
                known_peers.peers[known_peers.count].id = peer_id;
                strcpy(known_peers.peers[known_peers.count].hostname, peer_hostname);
                known_peers.peers[known_peers.count].port = peer_port;
                known_peers.peers[known_peers.count].node_type = peer_type;
                known_peers.peers[known_peers.count].socket = sender_sock;
                known_peers.peers[known_peers.count].is_connected = 1;
                known_peers.count++;
                
                printf("Êã ÅÖÇİÉ ÚŞÏÉ ÌÏíÏÉ: %s:%d (ID: %lu)\n", 
                      peer_hostname, peer_port, peer_id);
            }
            
            // ÇáÑÏ ÈÑÓÇáÉ ãÕÇİÍÉ
            Message response;
            response.type = MSG_HANDSHAKE_ACK;
            sprintf(response.data, "%lu|%s|%d|%d", 
                   current_node.id, current_node.hostname, 
                   current_node.port, current_node.node_type);
            
            send_message(sender_sock, &response);
            break;
        }
        
        case MSG_PEER_LIST_REQUEST: {
            // ÅÑÓÇá ŞÇÆãÉ ÇáÚŞÏ ÇáãÚÑæİÉ
            Message response;
            response.type = MSG_PEER_LIST;
            
            char peer_list[BUFFER_SIZE] = "";
            for (int i = 0; i < known_peers.count; i++) {
                char peer_info[256];
                sprintf(peer_info, "%lu|%s|%d|%d;", 
                       known_peers.peers[i].id, 
                       known_peers.peers[i].hostname,
                       known_peers.peers[i].port,
                       known_peers.peers[i].node_type);
                
                // ÇáÊÃßÏ ãä ÚÏã ÊÌÇæÒ ÍÌã ÇáÈíÇäÇÊ
                if (strlen(peer_list) + strlen(peer_info) < BUFFER_SIZE - 1) {
                    strcat(peer_list, peer_info);
                }
            }
            
            strcpy(response.data, peer_list);
            send_message(sender_sock, &response);
            break;
        }
        
        case MSG_PEER_LIST: {
            // ÇÓÊŞÈÇá ŞÇÆãÉ ÇáÚŞÏ ãä ÚŞÏÉ ÃÎÑì
            char* peer_info = strtok(message->data, ";");
            while (peer_info != NULL) {
                unsigned long peer_id;
                char peer_hostname[256];
                int peer_port, peer_type;
                
                sscanf(peer_info, "%lu|%255[^|]|%d|%d", 
                      &peer_id, peer_hostname, &peer_port, &peer_type);
                
                // ÊÌÇåá ÇáÚŞÏÉ ÇáÍÇáíÉ
                if (peer_id == current_node.id) {
                    peer_info = strtok(NULL, ";");
                    continue;
                }
                
                // ÇáÊÍŞŞ ãä ÚÏã æÌæÏ ÇáÚŞÏÉ ãÓÈŞÇğ
                int exists = 0;
                for (int i = 0; i < known_peers.count; i++) {
                    if (known_peers.peers[i].id == peer_id) {
                        exists = 1;
                        break;
                    }
                }
                
                // ãÍÇæáÉ ÇáÇÊÕÇá ÈÇáÚŞÏÉ ÅĞÇ áã Êßä ãæÌæÏÉ ÈÇáİÚá
                if (!exists && known_peers.count < MAX_PEERS) {
                    printf("ãÍÇæáÉ ÇáÇÊÕÇá ÈÚŞÏÉ ÌÏíÏÉ: %s:%d\n", peer_hostname, peer_port);
                    connect_to_peer(peer_hostname, peer_port);
                }
                
                peer_info = strtok(NULL, ";");
            }
            break;
        }
        
        case MSG_TRANSACTION: {
            // ÇÓÊŞÈÇá ãÚÇãáÉ ÌÏíÏÉ (ÚáÇãÉ ØÇáÈ)
            Transaction transaction;
            deserialize_transaction(message->data, &transaction);
            
            printf("ÇÓÊŞÈÇá ãÚÇãáÉ ÌÏíÏÉ (ID: %lu)\n", transaction.id);
            
            // ÇáÊÍŞŞ ãä ÕÍÉ ÇáãÚÇãáÉ
            if (verify_transaction(&transaction)) {
                // ÅÖÇİÉ ÇáãÚÇãáÉ Åáì ÇáÏİÊÑ
                if (add_transaction_to_ledger(&transaction)) {
                    printf("Êã ÅÖÇİÉ ÇáãÚÇãáÉ Åáì ÇáÏİÊÑ\n");
                    
                    // äÔÑ ÇáãÚÇãáÉ Åáì ÈÇŞí ÇáÚŞÏ
                    propagate_transaction(&transaction);
                } else {
                    printf("İÔá ÅÖÇİÉ ÇáãÚÇãáÉ Åáì ÇáÏİÊÑ\n");
                }
            } else {
                printf("ÇáãÚÇãáÉ ÛíÑ ÕÇáÍÉ¡ Êã ÑİÖåÇ\n");
            }
            break;
        }
        
        case MSG_QUERY_GRADE: {
            // ØáÈ ÇÓÊÚáÇã Úä ÚáÇãÇÊ ØÇáÈ
            char student_id[64];
            strcpy(student_id, message->data);
            
            // ÇáÈÍË Úä ÚáÇãÇÊ ÇáØÇáÈ
            Message response;
            response.type = MSG_QUERY_RESPONSE;
            
            if (get_student_grades(student_id, response.data, BUFFER_SIZE)) {
                // Êã ÇáÚËæÑ Úáì ÚáÇãÇÊ ÇáØÇáÈ
            } else {
                // áã íÊã ÇáÚËæÑ Úáì ÚáÇãÇÊ
                strcpy(response.data, "NO_GRADES_FOUND");
            }
            
            send_message(sender_sock, &response);
            break;
        }
        
        default:
            printf("ÇÓÊŞÈÇá äæÚ ÑÓÇáÉ ÛíÑ ãÚÑæİ: %d\n", message->type);
            break;
    }
}

// æÙíİÉ ãÚÇáÌÉ ÇáÑÓÇÆá İí ŞÇÆãÉ ÇáÇäÊÙÇÑ
void* message_processor(void* arg) {
    while (running) {
        pthread_mutex_lock(&message_queue_mutex);
        
        if (message_queue_size > 0) {
            // äÓÎ ÇáÑÓÇáÉ æãÚÇáÌÊåÇ
            Message message = message_queue[0];
            int sender_socket = message.sender_socket;
            
            // ÅÒÇÍÉ ÈÇŞí ÇáÑÓÇÆá
            for (int i = 0; i < message_queue_size - 1; i++) {
                message_queue[i] = message_queue[i + 1];
            }
            message_queue_size--;
            
            pthread_mutex_unlock(&message_queue_mutex);
            
            // ãÚÇáÌÉ ÇáÑÓÇáÉ ÎÇÑÌ ÇáŞİá
            process_message(sender_socket, &message);
        } else {
            pthread_mutex_unlock(&message_queue_mutex);
            usleep(10000); // ÇäÊÙÇÑ 10 ãááí ËÇäíÉ ÅĞÇ áã Êßä åäÇß ÑÓÇÆá
        }
    }
    
    return NULL;
}

// äÔÑ ãÚÇãáÉ Åáì ÌãíÚ ÇáÚŞÏ ÇáãÊÕáÉ
void propagate_transaction(Transaction* transaction) {
    Message msg;
    msg.type = MSG_TRANSACTION;
    serialize_transaction(transaction, msg.data, BUFFER_SIZE);
    
    for (int i = 0; i < known_peers.count; i++) {
        if (known_peers.peers[i].is_connected) {
            send_message(known_peers.peers[i].socket, &msg);
            printf("Êã äÔÑ ÇáãÚÇãáÉ Åáì ÇáÚŞÏÉ %lu\n", known_peers.peers[i].id);
        }
    }
}

// ÅäÔÇÁ æÅÖÇİÉ ãÚÇãáÉ ÚáÇãÉ ÌÏíÏÉ (ãä ŞÈá ãÄÓÓÉ ÊÚáíãíÉ İŞØ)
int create_grade_transaction(const char* student_id, const char* course_id, float grade, const char* evaluation) {
    // ÇáÊÍŞŞ ãä äæÚ ÇáÚŞÏÉ ÇáÍÇáíÉ
    if (current_node.node_type != NODE_EDUCATIONAL) {
        printf("İŞØ ÇáãÄÓÓÇÊ ÇáÊÚáíãíÉ íãßäåÇ ÅäÔÇÁ ãÚÇãáÇÊ ÇáÚáÇãÇÊ\n");
        return 0;
    }
    
    // ÅäÔÇÁ ÇáãÚÇãáÉ
    Transaction transaction;
    transaction.id = generate_transaction_id();
    transaction.timestamp = time(NULL);
    transaction.creator_id = current_node.id;
    
    // ÈäÇÁ ãÍÊæì ÇáãÚÇãáÉ
    sprintf(transaction.content, "GRADE|%s|%s|%.2f|%s", 
           student_id, course_id, grade, evaluation);
    
    // ÊæŞíÚ ÇáãÚÇãáÉ
    sign_transaction(&transaction);
    
    // ÅÖÇİÉ ÇáãÚÇãáÉ Åáì ÇáÏİÊÑ
    if (add_transaction_to_ledger(&transaction)) {
        // äÔÑ ÇáãÚÇãáÉ Åáì ÈÇŞí ÇáÚŞÏ
        propagate_transaction(&transaction);
        printf("Êã ÅäÔÇÁ æäÔÑ ãÚÇãáÉ ÚáÇãÉ ÌÏíÏÉ (ID: %lu)\n", transaction.id);
        return 1;
    } else {
        printf("İÔá ÅÖÇİÉ ÇáãÚÇãáÉ Åáì ÇáÏİÊÑ\n");
        return 0;
    }
}

// ÚÑÖ ŞÇÆãÉ ÇáÚŞÏ ÇáãÚÑæİÉ
void display_peers() {
    printf("\n=== ŞÇÆãÉ ÇáÚŞÏ ÇáãÚÑæİÉ (%d) ===\n", known_peers.count);
    for (int i = 0; i < known_peers.count; i++) {
        char* node_type_str;
        switch (known_peers.peers[i].node_type) {
            case NODE_EDUCATIONAL: node_type_str = "ãÄÓÓÉ ÊÚáíãíÉ"; break;
            case NODE_AUTHORITY: node_type_str = "åíÆÉ ÇÚÊãÇÏ"; break;
            case NODE_EMPLOYER: node_type_str = "ÌåÉ ÊæÙíİ"; break;
            case NODE_STUDENT: node_type_str = "ØÇáÈ"; break;
            default: node_type_str = "ÛíÑ ãÚÑæİ"; break;
        }
        
        printf("%d. ID: %lu, %s:%d, ÇáäæÚ: %s, ÇáÍÇáÉ: %s\n", 
              i+1, known_peers.peers[i].id,
              known_peers.peers[i].hostname,
              known_peers.peers[i].port,
              node_type_str,
              known_peers.peers[i].is_connected ? "ãÊÕá" : "ÛíÑ ãÊÕá");
    }
    printf("\n");
}

// ÚÑÖ ÇáŞÇÆãÉ ÇáÑÆíÓíÉ ááãÓÊÎÏã
void display_menu() {
    printf("\n=== äÙÇã ÏİÊÑ ãÚÇãáÇÊ ãæÒÚ áÊÓÌíá ÚáÇãÇÊ ÇáØáÇÈ ===\n");
    
    if (current_node.node_type == NODE_EDUCATIONAL) {
        printf("1. ÅÖÇİÉ ÚáÇãÉ ØÇáÈ ÌÏíÏÉ\n");
    }
    
    printf("2. ÚÑÖ ÚáÇãÇÊ ØÇáÈ\n");
    printf("3. ÇáÇÊÕÇá ÈÚŞÏÉ ÌÏíÏÉ\n");
    printf("4. ÚÑÖ ŞÇÆãÉ ÇáÚŞÏ ÇáãÚÑæİÉ\n");
    printf("5. ÚÑÖ ãÚáæãÇÊ ÇáÏİÊÑ\n");
    printf("0. ÎÑæÌ\n");
    printf("ÇÎÊíÇÑß: ");
}

// ãÚÇáÌÉ ÇÎÊíÇÑ ÇáãÓÊÎÏã
void handle_user_choice(int choice) {
    switch (choice) {
        case 1:
            if (current_node.node_type == NODE_EDUCATIONAL) {
                char student_id[64], course_id[64], evaluation[256];
                float grade;
                
                printf("ÅÏÎÇá ãÚÑİ ÇáØÇáÈ: ");
                scanf("%s", student_id);
                
                printf("ÅÏÎÇá ãÚÑİ ÇáãŞÑÑ: ");
                scanf("%s", course_id);
                
                printf("ÅÏÎÇá ÇáÚáÇãÉ: ");
                scanf("%f", &grade);
                
                printf("ÅÏÎÇá ÇáÊŞííã: ");
                getchar(); // ÇÓÊåáÇß ÓØÑ ÌÏíÏ
                fgets(evaluation, sizeof(evaluation), stdin);
                evaluation[strcspn(evaluation, "\n")] = '\0'; // ÍĞİ ÇáÓØÑ ÇáÌÏíÏ
                
                if (create_grade_transaction(student_id, course_id, grade, evaluation)) {
                    printf("Êã ÅÖÇİÉ ÇáÚáÇãÉ ÈäÌÇÍ\n");
                } else {
                    printf("İÔá ÅÖÇİÉ ÇáÚáÇãÉ\n");
                }
            } else {
                printf("İŞØ ÇáãÄÓÓÇÊ ÇáÊÚáíãíÉ íãßäåÇ ÅÖÇİÉ ÚáÇãÇÊ\n");
            }
            break;
            
        case 2: {
            char student_id[64];
            printf("ÅÏÎÇá ãÚÑİ ÇáØÇáÈ ááÈÍË Úä ÚáÇãÇÊå: ");
            scanf("%s", student_id);
            
            char grades[BUFFER_SIZE];
            if (get_student_grades(student_id, grades, BUFFER_SIZE)) {
                printf("\n=== ÚáÇãÇÊ ÇáØÇáÈ %s ===\n", student_id);
                printf("%s\n", grades);
            } else {
                printf("áã íÊã ÇáÚËæÑ Úáì ÚáÇãÇÊ ááØÇáÈ %s\n", student_id);
            }
            break;
        }
            
        case 3: {
            char hostname[256];
            int port;
            
            printf("ÅÏÎÇá ÇÓã ÇáãÖíİ ááÚŞÏÉ: ");
            scanf("%s", hostname);
            
            printf("ÅÏÎÇá ÑŞã ÇáãäİĞ: ");
            scanf("%d", &port);
            
            if (connect_to_peer(hostname, port) >= 0) {
                printf("Êã ÇáÇÊÕÇá ÈÇáÚŞÏÉ ÈäÌÇÍ\n");
            } else {
                printf("İÔá ÇáÇÊÕÇá ÈÇáÚŞÏÉ\n");
            }
            break;
        }
            
        case 4:
            display_peers();
            break;
            
        case 5:
            display_ledger_info();
            break;
            
        case 0:
            running = 0;
            printf("ÌÇÑí ÅäåÇÁ ÇáÈÑäÇãÌ...\n");
            break;
            
        default:
            printf("ÇÎÊíÇÑ ÛíÑ ÕÇáÍ\n");
            break;
    }
}

// ãÚÇáÌ ÅÔÇÑÇÊ ÇáÇäŞØÇÚ
void handle_signal(int sig) {
    if (sig == SIGINT || sig == SIGTERM) {
        printf("\nÊã ÇÓÊáÇã ÅÔÇÑÉ ÅäåÇÁ¡ ÌÇÑí ÅÛáÇŞ ÇáÈÑäÇãÌ...\n");
        running = 0;
    }
}

// ===== ÇáÏÇáÉ ÇáÑÆíÓíÉ =====
int main(int argc, char* argv[]) {
    // ÊÚííä ãÚÇáÌ ÇáÅÔÇÑÇÊ
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    
    int port = DEFAULT_PORT;
    char node_type[20] = "edu"; // ÇİÊÑÇÖí: ãÄÓÓÉ ÊÚáíãíÉ
    
    // ãÚÇáÌÉ ÇáãÚÇãáÇÊ
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-p") == 0 && i+1 < argc) {
            port = atoi(argv[i+1]);
            i++;
        } else if (strcmp(argv[i], "-t") == 0 && i+1 < argc) {
            strcpy(node_type, argv[i+1]);
            i++;
        }
    }
    
    // ÊåíÆÉ ÇáÚŞÏÉ
    init_node(port, node_type);
    
    // ÅäÔÇÁ ÓæßÊ ÇáÇÓÊãÇÚ
    int server_socket = create_server_socket(port);
    if (server_socket < 0) {
        fprintf(stderr, "İÔá ÅäÔÇÁ ÓæßÊ ÇáÇÓÊãÇÚ Úáì ÇáãäİĞ %d\n", port);
        return 1;
    }
    
    printf("ÇáÚŞÏÉ ÊÓÊãÚ Úáì ÇáãäİĞ %d...\n", port);
    
    // ÅäÔÇÁ ÎíØ áãÚÇáÌÉ ÇáÑÓÇÆá
    pthread_t processor_thread;
    if (pthread_create(&processor_thread, NULL, message_processor, NULL) < 0) {
        perror("İÔá ÅäÔÇÁ ÎíØ ãÚÇáÌÉ ÇáÑÓÇÆá");
        close(server_socket);
        return 1;
    }
    
    // ÅäÔÇÁ ÎíØ áŞÈæá ÇáÇÊÕÇáÇÊ
    pthread_t connection_thread;
    if (pthread_create(&connection_thread, NULL, accept_connections, &server_socket) < 0) {
        perror("İÔá ÅäÔÇÁ ÎíØ ŞÈæá ÇáÇÊÕÇáÇÊ");
        running = 0;
        pthread_join(processor_thread, NULL);
        close(server_socket);
        return 1;
    }
    
    // ÍáŞÉ ÇáŞÇÆãÉ ÇáÑÆíÓíÉ
    while (running) {
        display_menu();
        
        int choice;
        if (scanf("%d", &choice) == 1) {
            handle_user_choice(choice);
        } else {
            // ÊäÙíİ ÇáãÏÎáÇÊ ÛíÑ ÇáÕÇáÍÉ
            scanf("%*s");
            printf("ÇÎÊíÇÑ ÛíÑ ÕÇáÍ\n");
        }
    }
    
    // ÇäÊÙÇÑ ÇäÊåÇÁ ÇáÎíæØ
    pthread_join(connection_thread, NULL);
    pthread_join(processor_thread, NULL);
    
    // ÅÛáÇŞ ÌãíÚ ÇáÇÊÕÇáÇÊ
    for (int i = 0; i < known_peers.count; i++) {
        if (known_peers.peers[i].is_connected) {
            close(known_peers.peers[i].socket);
        }
    }
    
    close(server_socket);
    
    printf("Êã ÅäåÇÁ ÇáÈÑäÇãÌ\n");
    return 0;
}