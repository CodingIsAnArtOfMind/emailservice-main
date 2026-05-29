package com.example.emailservice.Consumers;

import com.example.emailservice.Dtos.SendEmailMessageDto;
import com.example.emailservice.Utils.EmailUtil;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.mail.Authenticator;
import jakarta.mail.PasswordAuthentication;
import jakarta.mail.Session;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Properties;

@Service
public class SendEmailConsumer {
    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "sendEmail", groupId = "emailService")
    public void handleSendEmail(String message){
        try {
            SendEmailMessageDto sendEmailMessageDto = objectMapper.readValue(message,SendEmailMessageDto.class);
            final String fromEmail = "anuragbatch@gmail.com"; //requires valid gmail id
            final String password = "ptykogfbncyuyggj"; // correct password for gmail id
            final String toEmail = sendEmailMessageDto.getTo();
            final String subject = sendEmailMessageDto.getSubject();
            final String body = sendEmailMessageDto.getBody();// can be any email id

            System.out.println("TLSEmail Start");
            Properties props = new Properties();
            props.put("mail.smtp.host", "smtp.gmail.com"); //SMTP Host
            props.put("mail.smtp.port", "587"); //TLS Port
            props.put("mail.smtp.auth", "true"); //enable authentication
            props.put("mail.smtp.starttls.enable", "true"); //enable STARTTLS

            //create Authenticator object to pass in Session.getInstance argument
            Authenticator auth = new Authenticator() {
                //override the getPasswordAuthentication method
                protected PasswordAuthentication getPasswordAuthentication() {
                    return new PasswordAuthentication(fromEmail, password);
                }
            };
            Session session = Session.getInstance(props, auth);

            EmailUtil.sendEmail(session, toEmail,subject, body);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }
}
