"use client";

/** The page for the address: every room, one room, or contacts. */
import dynamic from "next/dynamic";
import { usePathname } from "next/navigation";
import { useEffect } from "react";
import { appConfig } from "@/lib/app.config";
import { StreamsHome } from "./home";

const loadRoom = () => import("./room-view");
const RoomView = dynamic(() => loadRoom().then(module => module.RoomView));
const ContactsPage = dynamic(() => import("./contacts").then(module => module.ContactsPage));

export function Streams() {
  const page = usePathname().slice(appConfig.home.length + 1);
  // Opening a room is what people do next: have its code ready.
  useEffect(() => {
    const timer = setTimeout(() => void loadRoom(), 1_000);
    return () => clearTimeout(timer);
  }, []);
  if (!page) return <StreamsHome />;
  return page === "contacts" ? <ContactsPage /> : <RoomView key={page} id={page} />;
}
