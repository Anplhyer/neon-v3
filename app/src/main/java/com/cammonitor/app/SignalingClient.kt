package com.cammonitor.app

import android.util.Log
import org.eclipse.paho.client.mqttv3.IMqttActionListener
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.IMqttToken
import org.eclipse.paho.client.mqttv3.MqttAsyncClient
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.json.JSONObject
import java.security.MessageDigest
import java.util.UUID

class SignalingClient(
    cameraId: String,
    cameraPin: String,
    private val listener: Listener
) {
    interface Listener {
        fun onConnected()
        fun onDisconnected(reason: String)
        fun onOfferReceived(viewerId: String, sdp: String)
        fun onIceCandidateReceived(viewerId: String, candidateJson: JSONObject)
    }

    private val roomHash = sha256("camseg-v1:$cameraId:$cameraPin")
    private val topicToCam = "camseg/$roomHash/to_cam"
    private val clientId = "camdevice_" + UUID.randomUUID().toString().take(8)
    private var client: MqttAsyncClient? = null

    fun connect() {
        try {
            val mqttClient = MqttAsyncClient(BROKER_URI, clientId, MemoryPersistence())
            client = mqttClient

            mqttClient.setCallback(object : MqttCallbackExtended {
                override fun connectComplete(reconnect: Boolean, serverURI: String?) {
                    Log.d(TAG, "MQTT conectado (reconnect=$reconnect)")
                    subscribeToCamTopic()
                    listener.onConnected()
                }

                override fun connectionLost(cause: Throwable?) {
                    val msg = cause?.message ?: "conexão perdida"
                    Log.w(TAG, "MQTT desconectado: $msg")
                    listener.onDisconnected(msg)
                }

                override fun messageArrived(topic: String?, message: MqttMessage?) {
                    val payload = message?.toString() ?: return
                    handleIncomingMessage(payload)
                }

                override fun deliveryComplete(token: IMqttDeliveryToken?) = Unit
            })

            val options = MqttConnectOptions().apply {
                isCleanSession = true
                isAutomaticReconnect = true
                connectionTimeout = 15
                keepAliveInterval = 30
            }

            mqttClient.connect(options, null, object : IMqttActionListener {
                override fun onSuccess(asyncActionToken: IMqttToken?) {
                    Log.d(TAG, "Conexão inicial MQTT solicitada com sucesso")
                }

                override fun onFailure(asyncActionToken: IMqttToken?, exception: Throwable?) {
                    val msg = exception?.message ?: "falha ao conectar"
                    Log.e(TAG, "Erro ao conectar MQTT: $msg", exception)
                    listener.onDisconnected(msg)
                }
            })
        } catch (e: Exception) {
            Log.e(TAG, "Exceção ao inicializar MQTT", e)
            listener.onDisconnected(e.message ?: "erro interno")
        }
    }

    private fun subscribeToCamTopic() {
        try {
            client?.subscribe(topicToCam, 1)
            Log.d(TAG, "Inscrito no canal privado da câmera")
        } catch (e: Exception) {
            Log.e(TAG, "Erro ao se inscrever no tópico", e)
        }
    }

    private fun handleIncomingMessage(payload: String) {
        try {
            val json = JSONObject(payload)
            val type = json.optString("type")
            val viewerId = json.optString("viewerId")
            if (viewerId.isBlank()) return

            when (type) {
                "offer" -> {
                    val sdp = json.optString("sdp")
                    if (sdp.isNotBlank()) {
                        listener.onOfferReceived(viewerId, sdp)
                    }
                }
                "ice" -> {
                    val candidate = json.optJSONObject("candidate")
                    if (candidate != null) {
                        listener.onIceCandidateReceived(viewerId, candidate)
                    }
                }
            }
        } catch (e: Exception) {
            Log.e(TAG, "Erro ao processar mensagem MQTT", e)
        }
    }

    fun sendAnswer(viewerId: String, sdp: String) {
        val payload = JSONObject().apply {
            put("type", "answer")
            put("sdp", sdp)
        }
        publishToViewer(viewerId, payload.toString())
    }

    fun sendIceCandidate(viewerId: String, candidate: String, sdpMid: String, sdpMLineIndex: Int) {
        val candJson = JSONObject().apply {
            put("candidate", candidate)
            put("sdpMid", sdpMid)
            put("sdpMLineIndex", sdpMLineIndex)
        }
        val payload = JSONObject().apply {
            put("type", "ice")
            put("candidate", candJson)
        }
        publishToViewer(viewerId, payload.toString())
    }

    private fun publishToViewer(viewerId: String, jsonString: String) {
        try {
            val mqttClient = client ?: return
            if (!mqttClient.isConnected) return
            val topic = "camseg/$roomHash/to_viewer/$viewerId"
            val msg = MqttMessage(jsonString.toByteArray(Charsets.UTF_8)).apply {
                qos = 1
            }
            mqttClient.publish(topic, msg)
        } catch (e: Exception) {
            Log.e(TAG, "Erro ao publicar resposta MQTT", e)
        }
    }

    fun disconnect() {
        try {
            client?.let {
                if (it.isConnected) {
                    it.disconnectForcibly(1000, 1000)
                }
                it.close()
            }
        } catch (e: Exception) {
            Log.w(TAG, "Erro ao fechar cliente MQTT", e)
        } finally {
            client = null
        }
    }

    companion object {
        private const val TAG = "SignalingClient"
        private const val BROKER_URI = "ssl://broker.hivemq.com:8883"

        fun sha256(input: String): String {
            val bytes = MessageDigest.getInstance("SHA-256")
                .digest(input.toByteArray(Charsets.UTF_8))
            return bytes.joinToString("") { "%02x".format(it) }
        }
    }
}
