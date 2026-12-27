-- One database per service; services never read each other's tables.
CREATE DATABASE gateway;
CREATE DATABASE clips;
CREATE DATABASE uploads;
CREATE DATABASE transcode;
